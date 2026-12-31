"""Write ``tests/fixtures/v2_1``: data as the releases 2.1.0 and 2.0.0 leave it, for the tests of
3.0 that read old data (the upgrade of format 2, the snapshots of version 1, the files of 2.x).

Run it with the release, never with this tree: a venv with ``patternstudio==2.1.0`` (or its
source tree first on ``PYTHONPATH``, with its ``tests`` package, which holds the fake Kafka log)::

    PYTHONPATH=<2.1.0 tree> python scripts/make_2_1_fixtures.py tests/fixtures/v2_1 "tag v2.1.0"
    PYTHONPATH=<2.0.0 tree> python scripts/make_2_1_fixtures.py tests/fixtures/v2_1 "tag v2.0.0"

With 2.1.0 it writes:

* ``store.sqlite``: the SQLite store of the API, with rules of every kind (windows of the three
  types, sequences, an absence, ``all_of`` and ``any_of``, a switched-off rule, a rule with several
  versions, a deleted rule still to be removed from the workers), two streams, and ``r-text``,
  which compares a text with ``>``: 2.1 took it (it never matched), 3.0 refuses it (R10).
* ``config_records.jsonl`` and ``rules_topic.jsonl``: the records that the API of 2.1 wrote into
  the config topic and the rules topic for the same rules, in order: one JSON object per line,
  ``{"offset": n, "key": text, "value": text or null}`` (``null`` value: a tombstone). Records
  of aborted transactions and markers are left out, as a ``read_committed`` reader sees the
  topics; they take up offsets, which the config topic names (``rules_offset``).
* ``export.sqlite``: what ``export-db`` of 2.1 writes from that config topic.
* ``snapshots/<name>.json``: for one rule each, a snapshot of the 2.1 engine taken between two
  runs of events, and the matches that 2.1 gave after it.

With 2.0.0 it writes ``store_2_0.sqlite``: the same SQLite rules, as 2.0.0 stores them.

``MANIFEST.json`` names the release that wrote each file, and under ``source <version>`` the tree
that release came from (the second argument). The files of 2.1.0 were first made from branch
``v2.1`` at ed9fc34, before the tag: once ``v2.1.0`` is tagged, run the script again with the
tree of the tag (``note`` in the manifest says so). The script is deterministic, but for the
random operation ids of ``config_records.jsonl``. Nothing here reads the network.
"""

from __future__ import annotations

import json
import sqlite3
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

import patternstudio

CLOCK_START = 1_767_225_600_000  # 2026-01-01T00:00:00Z, so that times do not depend on the run


def cmp(field: str, op: str, value: Any = None) -> dict[str, Any]:
    return {"kind": "cmp", "field": field, "op": op, "value": value}


def event(stream: str = "default", where: dict[str, Any] | None = None, alias: str | None = None):
    found: dict[str, Any] = {"kind": "event", "stream": stream}
    if where is not None:
        found["where"] = where
    if alias is not None:
        found["alias"] = alias
    return found


def doc(rule_id: str, pattern: dict[str, Any], **extra: Any) -> dict[str, Any]:
    return {"ir_version": 2, "id": rule_id, "name": f"name {rule_id}", "pattern": pattern, **extra}


def window(kind: str, agg: str, op: str, value: Any, **spec: Any) -> dict[str, Any]:
    return {
        "kind": "window",
        "stream": "sensors",
        "window": {"type": kind, **spec},
        "field": "temp",
        "agg": agg,
        "op": op,
        "value": value,
    }


HOT = doc("r-hot", event("sensors", cmp("temp", ">", 80)), partition_by=["device"])
RULES: list[dict[str, Any]] = [
    HOT,
    doc("r-text", event("sensors", cmp("temp", ">", "75")), description="a text on '>'"),
    doc("r-tumble", window("tumbling", "count", ">=", 3, size_ms=60_000), partition_by=["device"]),
    doc("r-slide", window("sliding", "avg", ">", 50, size_ms=10_000)),
    doc("r-session", window("session", "max", ">", 90, gap_ms=5_000), severity="critical"),
    doc(
        "r-seq",
        {
            "kind": "sequence",
            "steps": [
                {
                    "event": event("logins", cmp("ok", "==", False), "fail"),
                    "quantifier": {"min": 3, "max": None},
                },
                {"event": event("logins", cmp("ok", "==", True), "ok")},
            ],
            "within_ms": 60_000,
        },
        partition_by=["user"],
    ),
    doc(
        "r-absence",
        {
            "kind": "sequence",
            "steps": [
                {"event": event("orders", alias="order")},
                {"event": event("payments"), "mode": "not"},
            ],
            "within_ms": 30_000,
        },
        partition_by=["order"],
    ),
    doc(
        "r-join",
        {
            "kind": "all_of",
            "items": [event("doors", cmp("open", "==", True)), event("motion")],
            "within_ms": 10_000,
        },
    ),
    doc(
        "r-any",
        {
            "kind": "any_of",
            "items": [
                event("sensors", cmp("temp", "between", [100, 200])),
                window("tumbling", "sum", ">", 1000, size_ms=60_000),
            ],
        },
    ),
    doc("r-d", event("logs", cmp("line", "regex", r"\d+")), tags=["regex"]),
    doc("r-off", event("sensors", cmp("temp", "<", -10)), enabled=False),
    doc("r-out", event("sensors", cmp("temp", "exists")), output={}),
]
"""Every rule is valid in 2.0 and 2.1; each id says what it shows."""

VERSIONS = [
    HOT | {"description": "first"},
    HOT | {"description": "second"},
    HOT | {"description": "third", "severity": "warning"},
]
"""``r-hot`` has three versions: it is created as the first and replaced twice."""
DELETED = doc("r-gone", event("sensors"))
STREAMS = {"sensors": ({"temp": "number", "device": "string"}, "of the hall"), "logins": ({}, "")}


class Clock:
    def __init__(self) -> None:
        self.now = CLOCK_START

    def __call__(self) -> int:
        self.now += 1_000
        return self.now


def make_store(path: Path) -> None:
    """The rules as the API of this release stores them (``Rule.model_validate`` of the body)."""
    from patternstudio.api.store import SqliteRuleStore
    from patternstudio.api.streams import SqliteStreamRegistry
    from patternstudio.ir.models import Rule

    store = SqliteRuleStore(str(path), clock=Clock())
    try:
        for number, version in enumerate(VERSIONS):
            rule = Rule.model_validate(version)
            if number:
                store.replace(rule, note=f"change {number}")
            else:
                store.create(rule, note="made")
        for document in [*RULES[1:], DELETED]:
            store.create(Rule.model_validate(document))
        for document in [*RULES, DELETED]:
            store.mark_deploy(document["id"], "deployed")
        store.delete(DELETED["id"])  # its removal from the workers is still to do
    finally:
        store.close()
    streams = SqliteStreamRegistry(str(path))
    try:
        for name, (fields, description) in STREAMS.items():
            from patternstudio.api.streams import StreamSchema

            streams.put(name, StreamSchema(fields, description))
    finally:
        streams.close()
    with sqlite3.connect(path) as conn:
        conn.execute("PRAGMA journal_mode=DELETE")  # one file, without -wal and -shm
    conn.close()


def make_topics(out: Path) -> None:
    """The config topic and the rules topic, as the replicated API of 2.1 writes them, and the
    export of that config topic."""
    from patternstudio.api.config_reader import ConfigFollower
    from patternstudio.api.config_repair import settle_meta
    from patternstudio.api.config_transfer import KeepingState, export_db
    from patternstudio.api.streams import StreamSchema
    from patternstudio.ir.models import Rule
    from tests.unit.api.fake_log import BOOTSTRAP
    from tests.unit.api.kafka_changes import CONFIG, META, Cluster, follower_options
    from tests.unit.api.kafka_changes import RULES as RULES_TOPIC

    cluster = Cluster()
    try:
        one = cluster.instance(clock=Clock())
        settle_meta(one.writer, META, {})
        for number, version in enumerate(VERSIONS):
            rule = Rule.model_validate(version)
            if number:
                one.do(lambda change, r=rule, n=number: change.rules.replace(r, f"change {n}"))
            else:
                one.do(lambda change, r=rule: change.rules.create(r, "made"))
        for document in [*RULES[1:], DELETED]:
            rule = Rule.model_validate(document)
            one.do(lambda change, r=rule: change.rules.create(r))
        one.do(lambda change: change.rules.delete(DELETED["id"]))
        for name, (fields, description) in STREAMS.items():
            schema = StreamSchema(fields, description)
            one.do(lambda change, n=name, s=schema: change.streams.put(n, s))
        for topic, name in ((CONFIG, "config_records.jsonl"), (RULES_TOPIC, "rules_topic.jsonl")):
            entries = cluster.log.committed_entries(cluster.log.topics[topic].logs[0])
            lines = [
                json.dumps(
                    {"offset": offset, "key": _text(e.key), "value": _text(e.value)},
                    ensure_ascii=False,
                    sort_keys=True,
                )
                for offset, e in entries
                if e.key is not None
            ]
            (out / name).write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
        reader = ConfigFollower(BOOTSTRAP, CONFIG, KeepingState(), **follower_options(cluster.log))
        reader.start()
        try:
            assert reader.wait_loaded(20)
            export_db(out / "export.sqlite", reader)
        finally:
            reader.stop()
    finally:
        cluster.close()


def _text(data: bytes | None) -> str | None:
    return None if data is None else data.decode("utf-8")


Event = dict[str, Any]


def _events(stream: str, rows: list[tuple[int, dict[str, Any]]]) -> list[Event]:
    return [{"stream": stream, "ts_ms": ts, "event": body} for ts, body in rows]


def _sensors() -> list[Event]:
    temps = [40, 55, 60, 95, 70, 30, 85, 92, 99, 20, 65, 75, 88, 91, 50, 45]
    return _events(
        "sensors",
        [(i * 4_000, {"device": "d1" if i % 3 else "d2", "temp": t}) for i, t in enumerate(temps)],
    )


def _logins() -> list[Event]:
    oks = [False, False, False, True, False, False, False, False, True, True, False, True]
    return _events("logins", [(i * 5_000, {"user": "u1", "ok": ok}) for i, ok in enumerate(oks)])


def _orders() -> list[Event]:
    rows: list[Event] = []
    for i in range(8):
        rows += _events("orders", [(i * 20_000, {"order": f"o{i}"})])
        if i % 2:
            rows += _events("payments", [(i * 20_000 + 5_000, {"order": f"o{i}"})])
    return rows


def _doors() -> list[Event]:
    rows: list[Event] = []
    for i in range(10):
        rows += _events("doors", [(i * 7_000, {"open": i % 2 == 0})])
        rows += _events("motion", [(i * 7_000 + 3_000 * (i % 3), {"zone": "a"})])
    return sorted(rows, key=lambda e: e["ts_ms"])


SNAPSHOTS: dict[str, tuple[str, Callable[[], list[Event]], int]] = {
    "tumbling": ("r-tumble", _sensors, 7),
    "sliding": ("r-slide", _sensors, 6),
    "session": ("r-session", _sensors, 9),
    "sequence": ("r-seq", _logins, 5),
    "absence": ("r-absence", _orders, 7),
    "all_of": ("r-join", _doors, 9),
    "any_of": ("r-any", _sensors, 8),
}
"""Name of the file: the rule, its events, and how many of them come at least before the
snapshot (more if the state is empty there)."""


def _matches(found: list[Any]) -> list[dict[str, Any]]:
    return [
        {
            "match_id": m.match_id,
            "rule_id": m.rule_id,
            "ts_ms": m.ts_ms,
            "partition_key": list(m.partition_key),
            "event_ids": list(m.event_ids),
            "details": m.details,
        }
        for m in found
    ]


def _run(engine: Any, events: list[Event], first: int) -> list[Any]:
    found: list[Any] = []
    for number, item in enumerate(events, start=first):
        found += engine.on_event(item["event"], item["ts_ms"], item["stream"], f"t:0:{number}")
    return found


def make_snapshots(out: Path) -> None:
    from patternstudio.engine import Engine
    from patternstudio.ir.models import Rule

    folder = out / "snapshots"
    folder.mkdir(exist_ok=True)
    documents = {d["id"]: d for d in RULES}
    for name, (rule_id, make_events, cut) in SNAPSHOTS.items():
        events = make_events()
        while True:  # the first cut from ``cut`` on with open state
            engine = Engine()
            engine.add_rule(Rule.model_validate(documents[rule_id]))
            matched = _run(engine, events[:cut], 0)
            snapshot = json.loads(json.dumps(engine.snapshot()))
            if snapshot["partitions"].get(rule_id):
                break
            cut += 1
        before, after = events[:cut], events[cut:]
        end = events[-1]["ts_ms"] + 120_000
        later = Engine()
        later.restore(snapshot)
        continued = _run(later, after, cut) + later.on_watermark(end)
        whole = Engine()
        whole.add_rule(Rule.model_validate(documents[rule_id]))
        straight = _run(whole, events, 0) + whole.on_watermark(end)
        assert [m.match_id for m in straight] == [m.match_id for m in matched + continued], name
        data = {
            "rule": documents[rule_id],
            "events_before": before,
            "snapshot": snapshot,
            "events_after": after,
            "first_event_number": cut,
            "event_id": "t:0:<number of the event, from 0>",
            "final_watermark_ms": end,
            "matches_before": _matches(matched),
            "matches_after": _matches(continued),
        }
        text = json.dumps(data, ensure_ascii=False, indent=1, sort_keys=True) + "\n"
        (folder / f"{name}.json").write_text(text, encoding="utf-8", newline="\n")


RERUN = (
    "The files of 2.1.0 were made before v2.1.0 was tagged: run scripts/make_2_1_fixtures.py again "
    "with the tree of tag v2.1.0, and give it as the source."
)


def _manifest(out: Path, files: list[str], source: str | None) -> None:
    path = out / "MANIFEST.json"
    found = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
    version = patternstudio.__version__
    found.update({name: f"patternstudio {version}" for name in files})
    if source is not None:
        found[f"source {version}"] = source
    if "tag v2.1.0" in found.get("source 2.1.0", ""):
        found.pop("note", None)
    elif "source 2.1.0" in found:
        found["note"] = RERUN
    path.write_text(
        json.dumps(found, indent=1, sort_keys=True) + "\n", encoding="utf-8", newline="\n"
    )


def main(argv: list[str]) -> int:
    if len(argv) not in (1, 2):
        print("usage: make_2_1_fixtures.py OUT_DIR [SOURCE]", file=sys.stderr)
        return 2
    out = Path(argv[0])
    source = argv[1] if len(argv) == 2 else None
    out.mkdir(parents=True, exist_ok=True)
    version = patternstudio.__version__
    if version == "2.0.0":
        target = out / "store_2_0.sqlite"
        target.unlink(missing_ok=True)
        make_store(target)
        _manifest(out, [target.name], source)
        return 0
    if version != "2.1.0":
        print(f"run this with patternstudio 2.1.0 or 2.0.0, not {version}", file=sys.stderr)
        return 2
    for name in ("store.sqlite", "export.sqlite"):
        (out / name).unlink(missing_ok=True)
    make_store(out / "store.sqlite")
    make_topics(out)
    make_snapshots(out)
    written = ["store.sqlite", "export.sqlite", "config_records.jsonl", "rules_topic.jsonl"]
    _manifest(out, written + [f"snapshots/{name}.json" for name in SNAPSHOTS], source)
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))

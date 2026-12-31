"""Three instances of the API with their state in Kafka, over a real broker.

Skipped unless ``PATTERNSTUDIO_KAFKA`` names a bootstrap server; see ``replicated.py`` for
``PATTERNSTUDIO_CLUSTER``. The broker may create topics by itself, which is its default.
"""

from __future__ import annotations

import json
import os
import random
import sqlite3
import subprocess
import sys
import threading
import time
from collections import Counter
from contextlib import closing
from pathlib import Path
from typing import Any

import httpx
import pytest

pytestmark = pytest.mark.integration

if not os.environ.get("PATTERNSTUDIO_KAFKA"):
    pytest.skip("PATTERNSTUDIO_KAFKA is not set", allow_module_level=True)
pytest.importorskip("confluent_kafka")
pytest.importorskip("fastapi")

import shared_writer as sw
from replicated import BOOTSTRAP, REPO, TOKEN, Api, ThreeApis, documents, rule, wait
from test_kafka_worker import _worker
from test_replicated_webhooks import kill_all

KILLS = {"tuned": 20, "defaults": 6}


def _state(api: Api) -> list[Any]:
    paths = ("/v2/rules", "/v2/rules/a/versions", "/v2/streams", "/v2/webhooks")
    state = [documents(api.http.get(path)) for path in paths]
    for webhook in state[3]["webhooks"]:  # these differ: one instance delivers it
        del webhook["owned"], webhook["stats"]
    return state


def _alerts(api: Api, rule_id: str) -> set[int]:
    answer = documents(api.http.get("/v2/alerts", params={"rule_id": rule_id, "limit": 1000}))
    return {next(iter(a["events"].values()))[0]["n"] for a in answer["alerts"]}


def _records(three: ThreeApis) -> list[tuple[bytes, bytes]]:
    topic = three.topics["rules"]
    sw.wait_until_settled(BOOTSTRAP, topic)
    end = sw.high_watermark(BOOTSTRAP, topic)
    return sw.read_all(BOOTSTRAP, topic, "read_committed", upto=end)[0]


def test_three_instances_are_one_api(three_apis: ThreeApis, tmp_path: Path) -> None:
    one, two, three = three_apis
    worker = _worker("worker", three_apis.topics.names, tmp_path / "state", tmp_path)
    try:
        assert one.http.post("/v2/rules", json=rule("a", "A")).status_code == 201
        wait(lambda: two.http.get("/v2/rules/a").status_code == 200, "the rule is on instance 2")
        changed = rule("a", "A", description="second")
        assert two.http.put("/v2/rules/a", json=changed).json()["version"] == 2
        assert three.http.post("/v2/rules", json=rule("off", "A")).status_code == 201
        assert one.http.post("/v2/rules/off/disable").status_code == 200
        fields = {"fields": {"t": "string"}}
        assert two.http.put("/v2/streams/default", json=fields).status_code == 201
        hook = {"url": "http://127.0.0.1:9/hook", "headers": {"X-Key": "secret"}}
        assert three.http.post("/v2/webhooks", json=hook).status_code == 201

        n = 0

        def seen_everywhere() -> bool:
            """Events go to one instance until an alert came: the worker loads the rule first."""
            nonlocal n
            n += 1
            sent = two.http.post("/v2/events", json={"events": [{"t": "A", "k": "x", "n": n}]})
            assert sent.status_code == 202 and sent.json()["accepted"] == 1, sent.text
            return all(_alerts(api, "a") for api in three_apis)

        wait(seen_everywhere, "an alert on every instance")
        assert not any(_alerts(api, "off") for api in three_apis)

        wait(lambda: _state(one) == _state(two) == _state(three), "all say the same")
        before, records = _state(one), _records(three_apis)
        assert [v["version"] for v in before[1]["versions"]] == [2, 1]
        assert len(before[3]["webhooks"]) == 1

        three_apis.stop()
        three_apis.start()
        assert [_state(api) for api in three_apis] == [before] * 3
        assert _records(three_apis) == records  # nothing was published again
        for api in three_apis:
            assert api.metric("config_foreign_rule_records_total") == 0
        last = n
        assert all(_alerts(api, "a") for api in three_apis)  # those from before the restart
        wait(
            lambda: seen_everywhere() and all(max(_alerts(api, "a")) > last for api in three_apis),
            "an alert after the restart",
        )
    finally:
        worker.terminate()
        try:
            worker.wait(60)
        except subprocess.TimeoutExpired:
            worker.kill()


def test_many_versions_and_a_large_one_on_another_instance(three_apis: ThreeApis) -> None:
    one, two, _ = three_apis
    large = "x" * 100_000  # more than one fetch of the client that reads single versions
    texts = [f"text {i}" for i in range(100)]
    texts[40] = large
    first = rule("a", "A") | _with_text(texts[0])
    assert one.http.post("/v2/rules", json=first).status_code == 201
    for text in texts[1:]:
        answer = one.http.put("/v2/rules/a", json=rule("a", "A") | _with_text(text))
        assert answer.status_code == 200, answer.text
    wait(lambda: two.http.get("/v2/rules/a").json().get("version") == 100, "version 100")
    began = time.monotonic()
    versions = documents(two.http.get("/v2/rules/a/versions", params={"limit": 100}))["versions"]
    print(f"100 versions were read in {time.monotonic() - began:.2f} s")
    assert [v["version"] for v in versions] == list(range(100, 0, -1))
    assert [_text(v["rule"]) for v in reversed(versions)] == texts
    restored = two.http.post("/v2/rules/a/versions/41/restore")
    assert restored.status_code == 200, restored.text
    assert _text(restored.json()["rule"]) == large


def _with_text(text: str) -> dict[str, Any]:
    values = [text[i : i + 1000] for i in range(0, len(text), 1000)]
    where = {"kind": "cmp", "field": "t", "op": "in", "value": values}
    return {"pattern": {"kind": "event", "where": where}}


def _text(document: dict[str, Any]) -> str:
    return "".join(document["pattern"]["where"]["value"])


def test_a_foreign_record_is_counted_and_replaced_at_the_next_start(
    three_apis: ThreeApis,
) -> None:
    one, topics = three_apis[0], three_apis.topics
    assert one.http.post("/v2/rules", json=rule("a", "A")).status_code == 201
    good = dict(_records(three_apis))
    topics.write("rules", "a", b'{"id": "a"}')
    topics.write("rules", "x", b'{"id": "x"}')
    name = "config_foreign_rule_records_total"
    for api in three_apis:
        wait(lambda api=api: api.metric(name) == 2, "both are counted")  # type: ignore[misc]
    assert dict(_records(three_apis))[b"a"] == b'{"id": "a"}'
    one.stop()
    one.start()
    one.wait_started()
    newest = dict(_records(three_apis))
    assert newest[b"a"] == good[b"a"] and not newest[b"x"]
    assert one.metric(name) == 2


def test_other_settings_are_refused(three_apis: ThreeApis, tmp_path: Path) -> None:
    other = Api("other", three_apis.topics, tmp_path, PATTERNSTUDIO_API_EVENT_KEY_FIELDS="u")
    other.start()
    assert other.process is not None
    try:
        assert other.process.wait(60) == 1
    finally:
        other.kill()
        other.http.close()
    log = other.logged()
    assert "event key fields" in log and "is 'k' there and 'u' here" in log, log
    assert "Traceback" not in log


def test_another_rules_topic_is_refused(three_apis: ThreeApis, tmp_path: Path) -> None:
    three_apis.topics.create("rules2")
    other = Api("other", three_apis.topics, tmp_path, rules="rules2")
    other.start()
    assert other.process is not None
    try:
        assert other.process.wait(60) == 1
    finally:
        other.kill()
        other.http.close()
    assert "rules topic (--rules-topic) is" in other.logged(), other.logged()


def test_live_rules_beside_a_config_topic_without_any_are_kept(three_apis: ThreeApis) -> None:
    one, topics = three_apis[0], three_apis.topics
    one.stop()
    for rule_id in ("a", "b"):
        topics.write("rules", rule_id, json.dumps(rule(rule_id, "A")).encode())
    before = dict(_records(three_apis))
    one.start()
    assert one.process is not None and one.process.wait(120) == 1
    assert "holds no rule, but rules topic" in one.logged() and "(a, b)" in one.logged()
    assert dict(_records(three_apis)) == before


def test_a_config_topic_that_is_deleted_is_never_filled_again(three_apis: ThreeApis) -> None:
    one, topics = three_apis[0], three_apis.topics
    assert one.http.post("/v2/rules", json=rule("a", "A")).status_code == 201
    wait(
        lambda: all(api.http.get("/v2/rules/a").status_code == 200 for api in three_apis),
        "the rule is everywhere",
    )
    topics.delete("config")

    def refused() -> None:
        for api in three_apis:
            answer = api.http.post("/v2/rules", json=rule("b", "B"))
            assert answer.status_code == 503, answer.text
            assert api.http.get("/v2/rules/a").status_code == 200

    refused()
    assert not topics.exists("config")
    topics.create("config")
    refused()
    refused()
    one.stop()
    one.start()
    assert one.process is not None and one.process.wait(120) == 1
    assert "holds no rule, but rules topic" in one.logged()
    committed = sw.committed_values(BOOTSTRAP, topics["config"])
    assert committed == []


def test_the_events_topic_becomes_shared_one_instance_after_the_other(
    three_apis: ThreeApis,
) -> None:
    old, *others = three_apis
    for api in others:
        assert api.stop() == 0
        api.events_option = "--shared-events-topic"
    for api in others:  # both at the same time
        api.start()
    for api in others:
        api.wait_started()
    new = others[0]
    steps = [{"event": {"kind": "event", "stream": s}} for s in ("a", "b")]
    join = rule("j", "x", pattern={"kind": "sequence", "within_ms": 60_000, "steps": steps})
    assert old.http.post("/v2/rules", json=join).status_code == 409
    assert new.http.post("/v2/rules", json=join).status_code == 201
    wait(lambda: old.http.get("/v2/rules/j").status_code == 200, "the first one has the rule")
    assert old.http.post("/v2/rules", json=rule("r", "x")).status_code == 201
    for api, stream, accepted in ((old, "default", 1), (old, "a", 0), (new, "a", 1)):
        answer = api.http.post(f"/v2/events/{stream}", json={"k": 1}).json()
        assert answer["accepted"] == accepted, answer
    wait(lambda: "Restart it with --shared-events-topic" in old.logged(), "it says what to do")

    assert old.stop() == 0
    old.start()
    assert old.process is not None and old.process.wait(90) == 1, old.logged()
    assert "is True there and False here" in old.logged()
    old.events_option = "--shared-events-topic"
    old.start()
    old.wait_started()
    assert old.http.get("/v2/rules/j").status_code == 200
    assert sum("is now a shared one" in api.logged() for api in three_apis) >= 1


def _database(path: Path) -> Path:
    """As the API of 2.0 leaves it, with rule ``a`` in three versions, ``off`` switched off, ``gone``
    deleted and one stream."""
    from patternstudio.api.store import SqliteRuleStore
    from patternstudio.api.streams import SqliteStreamRegistry, StreamSchema
    from patternstudio.ir.models import Rule

    store = SqliteRuleStore(str(path))
    for text in ("first", "second", "third"):
        document = rule("a", "A", description=text)
        if text == "first":
            store.create(Rule.model_validate(document), note="made")
        else:
            store.replace(Rule.model_validate(document), note=text)
    store.create(Rule.model_validate(rule("off", "B")))
    store.set_enabled("off", False)
    store.create(Rule.model_validate(rule("gone", "C")))
    store.delete("gone")
    store.close()
    streams = SqliteStreamRegistry(str(path))
    streams.put("sensors", StreamSchema({"t": "string"}, "of the hall"))
    streams.close()
    return path


A_PUBLISHED = (
    b'{"ir_version":3,"id":"a","name":"a","description":"third","severity":"info","enabled":true,'
    b'"tags":[],"pattern":{"kind":"event","stream":"default","alias":null,"where":{"kind":"cmp",'
    b'"field":"t","op":"==","value":"A"}},"partition_by":["k"],"time_semantics":"processing",'
    b'"allowed_lateness_ms":0,"skip":"skip_past_last","cooldown_ms":0}'
)
"""What the API publishes for rule ``a`` of :func:`_database`, as stored bytes. :func:`_database` is
written by this release (format 3); the bytes that 2.0 published are read in the tests of the 2.1
fixtures (Task 8 of 3.0)."""


def _export(three: ThreeApis, path: Path) -> subprocess.CompletedProcess[str]:
    command = [
        sys.executable, "-m", "patternstudio.api", "export-db", "--bootstrap", BOOTSTRAP,
        "--config-topic", three.topics["config"], str(path),
    ]  # fmt: skip
    env = {**os.environ, "PYTHONPATH": str(REPO)}
    return subprocess.run(
        command, check=False, capture_output=True, text=True, env=env, timeout=120
    )


def test_a_database_of_2_0_is_imported_once_and_exported(
    three_apis: ThreeApis, tmp_path: Path
) -> None:
    """The upgrade: the rules topic holds what the API of 2.0 published."""
    from patternstudio.api.store import SqliteRuleStore

    one, two, _ = three_apis
    db = _database(tmp_path / "rules.db")
    before = db.read_bytes()
    old = A_PUBLISHED
    three_apis.stop()
    three_apis.topics.write("rules", "a", old)
    one.extra = ["--import-db", str(db)]
    one.start()
    one.wait_started()
    assert "rules.db was imported into config topic" in one.logged(), one.logged()
    for api in (two, three_apis[2]):
        api.start()
    for api in three_apis:
        api.wait_started()
    wait(lambda: two.http.get("/v2/rules/a").status_code == 200, "the rule is on instance 2")
    versions = documents(two.http.get("/v2/rules/a/versions"))["versions"]
    assert [(v["version"], v["note"]) for v in versions] == [
        (3, "third"),
        (2, "second"),
        (1, "made"),
    ]
    assert documents(two.http.get("/v2/rules/off"))["rule"]["enabled"] is False
    assert two.http.get("/v2/rules/gone").status_code == 404
    assert [s["name"] for s in documents(two.http.get("/v2/streams"))["streams"]] == ["sensors"]
    records = _records(three_apis)
    assert [v for k, v in records if k == b"a"][-2:] == [old, old]  # equal content
    assert [v for k, v in records if k == b"gone"] == [None]
    assert db.read_bytes() == before

    one.stop()
    one.start()  # still with --import-db
    one.wait_started()
    wait(
        lambda: "was already imported (content" in one.logged(), "the second start imports nothing"
    )
    assert _records(three_apis) == records

    out = tmp_path / "out.db"
    done = _export(three_apis, out)
    assert done.returncode == 0, done.stdout + done.stderr
    store = SqliteRuleStore(str(out))
    try:
        assert [r.rule_id for r in store.list()] == ["a", "off"]
        assert [(v.version, v.note) for v in store.versions("a")] == [
            (1, "made"),
            (2, "second"),
            (3, "third"),
        ]
    finally:
        store.close()
    with sqlite3.connect(out) as conn:
        assert conn.execute("SELECT name FROM streams").fetchall() == [("sensors",)]
    conn.close()
    again = _export(three_apis, out)
    assert again.returncode == 1 and "exists" in again.stderr


@pytest.mark.parametrize("setting", sorted(KILLS))
def test_the_sdk_loses_nothing_while_the_instance_in_use_is_killed(
    three_apis: ThreeApis, tmp_path: Path, setting: str
) -> None:
    """One client of the three addresses: changes with ``expected_version``, events with
    ``retry_events`` and a stream, while the instance that it uses is killed 20 times (with more
    tries and reconnections than the defaults), or 6 times with the defaults of the SDK."""
    from patternstudio.sdk import Client

    by_port = {api.port: api for api in three_apis}
    used: dict[str, int] = {}
    sends: Counter[str] = Counter()

    def note(request: httpx.Request) -> None:
        kind = "stream" if request.url.path == "/v2/alerts/stream" else "call"
        used[kind] = int(request.url.port or 0)
        sends[f"{request.method} {request.url.path}"] += 1

    kills = KILLS[setting]
    addresses = [f"http://127.0.0.1:{api.port}" for api in three_apis]
    if setting == "tuned":
        http = httpx.Client(timeout=30, event_hooks={"request": [note]})
        client = Client(addresses, TOKEN, http=http, max_attempts=8, max_backoff_s=2)
        reconnects: dict[str, Any] = {"max_reconnects": 1000, "read_timeout_s": 20.0}
    else:
        client = Client(addresses, TOKEN)  # its own httpx.Client, 3 rounds, 15 s
        http = client._http
        http.event_hooks = {"request": [note]}
        reconnects = {}
    worker = _worker("worker", three_apis.topics.names, tmp_path / "state", tmp_path)
    seen: set[int] = set()
    problems: list[Any] = []
    stop = threading.Event()

    def follow() -> None:
        try:
            with closing(client.stream_alerts(**reconnects)) as stream:
                for alert in stream:
                    if alert.get("event") == "gap":
                        problems.append(alert)
                    elif alert.get("rule_id") == "ev":
                        seen.add(next(iter(alert["events"].values()))[0]["n"])
        except Exception as exc:  # noqa: BLE001 - reported below, unless the test has ended
            if not stop.is_set():
                problems.append(exc)

    try:
        client.rules.create(rule("ev", "E"))
        version = client.rules.create(rule("a", "A", description="start"))["version"]
        texts = ["start"]
        follower = threading.Thread(target=follow, daemon=True)
        follower.start()
        probe = 0

        def an_alert_comes() -> bool:  # the worker loads the rule first
            nonlocal probe
            probe -= 1
            client.ingest([{"t": "E", "k": "probe", "n": probe}])
            time.sleep(0.5)
            return bool(seen)

        wait(an_alert_comes, "the first alert")
        sent: list[int] = []
        n = 0
        kinds: list[str] = []
        for i in range(kills):
            kind = "stream" if i % 2 else "call"
            kinds.append(kind)
            victim = by_port[used[kind]]
            timer = threading.Timer(random.uniform(0.05, 0.4), kill_all, [victim])
            timer.start()
            for j in range(4):
                text = f"change {i}.{j}"
                out = client.rules.replace(
                    rule("a", "A", description=text), expected_version=version
                )
                assert out["version"] == version + 1, out
                version = out["version"]
                texts.append(text)
                batch = [{"t": "E", "k": f"k{m % 5}", "n": m} for m in range(n, n + 10)]
                n += 10
                result = client.ingest(batch, retry_events=True)
                assert result["rejected"] == [] and result["failed"] == [], result
                sent.extend(e["n"] for e in batch)
            client.streams.put("s", {"t": "string"}, description=f"round {i}")
            timer.join()
            victim.kill()
            victim.start()
            victim.wait_started()
        print(f"killed {kinds.count('call')} for calls, {kinds.count('stream')} for the stream")
        print(f"requests sent: {dict(sends)}")
        calls = 9 * kills - probe  # 4 replaces, 4 batches and a stream each round; the probes
        tried = sends["PUT /v2/rules/a"] + sends["POST /v2/events"] + sends["PUT /v2/streams/s"]
        assert tried - calls >= kinds.count("call")  # each kill made a call go on elsewhere
        assert sends["GET /v2/alerts/stream"] > kinds.count("stream")

        versions = client.rules.versions("a")
        assert [v["version"] for v in versions] == list(range(version, version - len(versions), -1))
        kept = [v["rule"]["description"] for v in reversed(versions)]
        assert version == len(texts) and kept == texts[-len(kept) :]  # none lost or doubled
        assert client.streams.get("s")["description"] == f"round {kills - 1}"
        wait(lambda: set(sent) <= seen, "every alert came by the stream", 120)
        assert problems == []
    finally:
        stop.set()
        client.close()
        http.close()
        worker.terminate()
        try:
            worker.wait(60)
        except subprocess.TimeoutExpired:
            worker.kill()


def test_the_config_topic_holds_no_secret_and_another_key_is_refused(
    three_apis: ThreeApis, tmp_path: Path
) -> None:
    """R18: a dump of the config topic, aborted records too, holds no secret of a webhook; an
    instance with another secret key ends with code 1, names both key ids and writes nothing."""
    from replicated import SECRET_KEY

    from patternstudio.api.secret_box import key_id

    one, two, _ = three_apis
    created = one.http.post(
        "/v2/webhooks",
        json={
            "url": "http://127.0.0.1:9/hooks/T0PSECRETPATH",
            "headers": {"Authorization": "Bearer S3CRET-123"},
        },
    )
    assert created.status_code == 201, created.text
    secret = created.json()["secret"]
    wait(lambda: len(documents(two.http.get("/v2/webhooks"))["webhooks"]) == 1, "the webhook")
    topic = three_apis.topics["config"]
    sw.wait_until_settled(BOOTSTRAP, topic)
    end = sw.high_watermark(BOOTSTRAP, topic)
    records = sw.read_all(BOOTSTRAP, topic, "read_uncommitted", upto=end)[0]
    assert records
    for record in records:
        for part in record:
            for found in (b"S3CRET-123", secret.encode(), b"T0PSECRETPATH"):
                assert found not in (part or b"")

    other_key = tmp_path / "other.key"
    other_key.write_bytes(bytes(range(100, 132)))
    other = Api(
        "other", three_apis.topics, tmp_path, PATTERNSTUDIO_API_SECRET_KEY_FILE=str(other_key)
    )
    other.start()
    assert other.process is not None
    try:
        assert other.process.wait(60) == 1
    finally:
        other.kill()
        other.http.close()
    log = other.logged()
    assert key_id(SECRET_KEY) in log and key_id(other_key.read_bytes()) in log, log
    assert "Traceback" not in log
    assert sw.high_watermark(BOOTSTRAP, topic) == end  # not even a barrier

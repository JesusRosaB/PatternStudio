"""The replicated API while instances, brokers and topics fail, over a real broker.

Skipped unless ``PATTERNSTUDIO_KAFKA`` names a bootstrap server; see ``replicated.py``. The tests
that cut a broker off need the three brokers of ``docker-compose.three.yml``
(``PATTERNSTUDIO_CLUSTER=1``). An instance is stopped at a step of a change by the wrapper
``stopping_api.py``. ``PATTERNSTUDIO_TEST_ROUNDS`` is the number of rounds of the test of 200
changes (3; 100 in the lab). The test of the workers of 2.0 takes their code from the tag
``v2.0.0`` of this repository, or from the directory ``PATTERNSTUDIO_TEST_2_0`` names.
"""

from __future__ import annotations

import io
import json
import os
import random
import subprocess
import sys
import threading
import time
import uuid
import zipfile
from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass, field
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
from cluster import CLUSTER, Cluster
from replicated import BOOTSTRAP, REPO, Api, ThreeApis, Topics, documents, rule, wait
from test_replicated_webhooks import OF_THE_THREE, Proxy, kill_all, suspend

POSITION = "PatternStudio-Config-Position"
ROUNDS = int(os.environ.get("PATTERNSTUDIO_TEST_ROUNDS", "3"))
NEXT_WRITER_S = 10.0
UNREADY_S = 35.0
"""A deliberate change from the brief's 30 s: the product is not ready 30 s after the last
confirmation (design 6.4), and confirmations are asked for every 5 s, so up to 35 s after a cut."""
OLD_TAG = "v2.0.0"
needs_cluster = pytest.mark.skipif(not CLUSTER, reason="PATTERNSTUDIO_CLUSTER is not 1")


def _code(answer: httpx.Response) -> str | None:
    if answer.status_code < 400:
        return None
    with suppress(ValueError, AttributeError):
        return str(answer.json()["error"]["code"])
    return "?"


def _texts(api: Api, rule_id: str, position: int = 0) -> dict[int, str]:
    """The description of each version of the rule."""
    headers = {POSITION: str(position)} if position else {}
    listed = api.http.get(f"/v2/rules/{rule_id}/versions?limit=100", headers=headers)
    found = documents(listed)["versions"]
    return {v["version"]: v["rule"].get("description", "") for v in found}


def _published(three: ThreeApis) -> dict[str, Any]:
    """The rules topic, compacted: the newest record of each key."""
    topic = three.topics["rules"]
    sw.wait_until_settled(BOOTSTRAP, topic)
    records, _ = sw.read_all(
        BOOTSTRAP, topic, "read_committed", upto=sw.high_watermark(BOOTSTRAP, topic)
    )
    return {key.decode(): None if value is None else json.loads(value) for key, value in records}


def _enabled_rules(api: Api, position: int) -> dict[str, Any]:
    listed = api.http.get("/v2/rules?limit=1000", headers={POSITION: str(position)})
    return {r["rule"]["id"]: r["rule"] for r in documents(listed)["rules"] if r["rule"]["enabled"]}


def _the_rules_topic_holds_the_enabled_rules(three: ThreeApis, position: int) -> None:
    live = {k: v for k, v in _published(three).items() if v is not None}
    enabled = _enabled_rules(three[-1], position)  # never one that was stopped
    assert set(live) == set(enabled)
    for rule_id, document in live.items():
        assert document.get("description") == enabled[rule_id].get("description"), rule_id


# -- 200 changes ------------------------------------------------------------------------------


@dataclass
class Changes:
    """What the clients were told, by the description that each change carried."""

    wanted: int
    done: list[tuple[str, str]] = field(default_factory=list)  # rule, text
    refused: list[tuple[str, str]] = field(default_factory=list)  # nothing was changed
    unsure: list[tuple[str, str]] = field(default_factory=list)  # outcome_unknown
    conflicts: int = 0
    position: int = 0
    lock: threading.Lock = field(default_factory=threading.Lock)
    errors: list[str] = field(default_factory=list)

    def more(self) -> bool:
        with self.lock:
            return len(self.done) < self.wanted and not self.errors


def _client(three: ThreeApis, ids: list[str], changes: Changes, seed: int) -> None:
    """Read a rule, then replace it with ``expected_version``, until enough are done."""
    rng = random.Random(seed)
    n = 0
    try:
        while changes.more():
            api, rule_id = rng.choice(three), rng.choice(ids)
            got = api.http.get(f"/v2/rules/{rule_id}", headers={POSITION: str(changes.position)})
            if got.status_code != 200:
                assert got.status_code == 503, got.text
                time.sleep(0.2)
                continue
            n += 1
            text = f"client {seed} change {n}"
            body = rule(rule_id, "A", description=text)
            answer = api.http.put(
                f"/v2/rules/{rule_id}",
                json=body,
                params={"expected_version": got.json()["version"]},
            )
            code = _code(answer)
            with changes.lock:
                if POSITION in answer.headers:
                    changes.position = max(changes.position, int(answer.headers[POSITION]))
                if answer.status_code == 200:
                    changes.done.append((rule_id, text))
                elif code == "version_conflict":
                    changes.conflicts += 1
                    changes.refused.append((rule_id, text))
                elif code == "outcome_unknown":
                    changes.unsure.append((rule_id, text))
                elif code in ("rules_busy", "backend_unavailable"):
                    changes.refused.append((rule_id, text))
                else:
                    raise AssertionError(f"{answer.status_code} {answer.text}")
    except BaseException as exc:
        with changes.lock:
            changes.errors.append(repr(exc))
        raise


def test_200_changes_to_10_rules_at_once(three_apis: ThreeApis) -> None:
    for round_ in range(ROUNDS):
        ids = [f"r{round_}-{i}" for i in range(10)]
        for rule_id in ids:
            created = three_apis[0].http.post("/v2/rules", json=rule(rule_id, "A", description="0"))
            assert created.status_code == 201, created.text
        changes = Changes(wanted=200)
        clients = [
            threading.Thread(target=_client, args=(three_apis, ids, changes, seed))
            for seed in range(10)
        ]
        began = time.monotonic()
        for client in clients:
            client.start()
        for client in clients:
            client.join(600)
        assert not changes.errors, changes.errors
        assert len(changes.done) >= changes.wanted
        print(
            f"round {round_}: {len(changes.done)} changes in {time.monotonic() - began:.1f} s, "
            f"{changes.conflicts} conflicts, {len(changes.unsure)} unknown outcomes, "
            f"{len(changes.refused) - changes.conflicts} refused"
        )
        for api in three_apis:
            for rule_id in ids:
                texts = _texts(api, rule_id, changes.position)
                assert sorted(texts) == list(range(1, len(texts) + 1)), texts  # no holes
                counted = list(texts.values())
                for done in changes.done:
                    if done[0] == rule_id:
                        assert counted.count(done[1]) == 1, (done, texts)
                for refused in changes.refused:
                    if refused[0] == rule_id:
                        assert refused[1] not in counted, (refused, texts)
                for unsure in changes.unsure:
                    if unsure[0] == rule_id:
                        assert counted.count(unsure[1]) <= 1, (unsure, texts)
                made = [t for r, t in changes.done + changes.unsure if r == rule_id]
                assert len(texts) == 1 + len([t for t in made if t in counted])
        _the_rules_topic_holds_the_enabled_rules(three_apis, changes.position)


# -- an instance stopped at each step ---------------------------------------------------------


@pytest.fixture
def stopping(three_apis: ThreeApis, tmp_path: Path) -> Callable[[int], Api]:
    """An instance that stops at the step, in place of ``three_apis[0]``."""

    def start(step: int) -> Api:
        three_apis[0].stop()
        where = tmp_path / "stops"
        where.mkdir()
        api = Api(
            "stopping",
            three_apis.topics,
            tmp_path,
            PATTERNSTUDIO_TEST_STOP_AT=str(step),
            PATTERNSTUDIO_TEST_STOP_DIR=str(where),
        )
        api.program = [str(Path(__file__).with_name("stopping_api.py"))]
        api.start()
        api.wait_started()
        three_apis[0].http.close()
        three_apis[0] = api  # closed with the others
        return api

    return start


def _why_not(answer: httpx.Response, api: Api, cluster: Cluster, topics: Topics) -> str:
    """For a change that an instance refused: what each broker says of the leaders of the config
    and rules topics, and the end of the log of the instance."""
    said = []
    for broker in (1, 2, 3):
        try:
            view = cluster._view(broker)
            parts = {name: view.partitions.get((topics[name], 0)) for name in ("config", "rules")}
            said.append(f"broker {broker}: {parts}")
        except OSError as exc:
            said.append(f"broker {broker}: {exc!r}")
    log = "\n".join(api.logged().splitlines()[-40:])
    return f"{answer.text}\n" + "\n".join(said) + f"\nthe end of the log of {api.name}:\n{log}"


def _until_done(api: Api, change: Callable[[], httpx.Response], limit_s: float) -> httpx.Response:
    """The first answer that is not 503, or the last one."""
    deadline = time.monotonic() + limit_s
    while True:
        answer = change()
        if answer.status_code != 503 or time.monotonic() >= deadline:
            return answer
        time.sleep(0.1)


@pytest.mark.parametrize("how", ["killed", "paused"])
@pytest.mark.parametrize("step", range(1, 7))
def test_instance_stopped_at_each_step(
    three_apis: ThreeApis, stopping: Callable[[int], Api], tmp_path: Path, step: int, how: str
) -> None:
    others = three_apis[1:]
    first = others[0].http.post("/v2/rules", json=rule("a", "A", description="first"))
    assert first.status_code == 201, first.text
    position = int(first.headers[POSITION])
    api = stopping(step)
    assert api.http.get("/v2/rules/a", headers={POSITION: str(position)}).status_code == 200
    where = tmp_path / "stops"
    (where / "armed").write_text("")
    answers: list[httpx.Response | Exception] = []

    def stopped_change() -> None:
        body = rule("a", "A", description="of the stopped one")
        try:
            answers.append(api.http.put("/v2/rules/a", json=body, params={"expected_version": 1}))
        except httpx.HTTPError as exc:
            answers.append(exc)

    thread = threading.Thread(target=stopped_change, daemon=True)
    thread.start()
    wait(lambda: (where / "reached").exists(), f"step {step} is reached", 30)
    if how == "killed":
        kill_all(api)
    else:
        suspend(api)
    stopped_at = time.monotonic()
    try:
        body = rule("a", "A", description="of another one")
        answer = _until_done(
            others[1], lambda: others[1].http.put("/v2/rules/a", json=body), NEXT_WRITER_S
        )
        took = time.monotonic() - stopped_at
        assert answer.status_code == 200, answer.text
        assert took < NEXT_WRITER_S, f"the next writer took {took:.1f} s"
        position = int(answer.headers[POSITION])
    finally:
        (where / "release").write_text("")
        if how == "paused":
            suspend(api, resume=True)
    thread.join(60)
    assert not thread.is_alive(), "the client of the stopped instance got no answer"
    texts = _texts(others[0], "a", position)
    print(f"took {took:.1f} s; the stopped one got {answers}; versions {texts}")
    if how == "paused":
        # The other change was committed while this one was suspended, so version 1 is not the
        # newest any more: the true answer is 409, or a 503 after which nothing was changed.
        [got] = answers
        assert isinstance(got, httpx.Response), got
        if got.status_code == 409:
            assert _code(got) == "version_conflict", got.text
        else:
            assert got.status_code == 503, got.text
        assert "of the stopped one" not in texts.values(), texts
        # awake, it says what the others say
        now = api.http.get("/v2/rules/a", headers={POSITION: str(position)})
        assert now.json()["version"] == max(texts), now.text
    else:
        assert "of the stopped one" not in texts.values(), texts
    assert texts[1] == "first" and list(texts.values()).count("of another one") == 1, texts
    assert sorted(texts) == list(range(1, len(texts) + 1))
    _the_rules_topic_holds_the_enabled_rules(three_apis, position)


# -- the leader of the config topic is cut off ------------------------------------------------


@needs_cluster
def test_config_leader_cut_off_with_an_instance_on_its_side(
    three_apis: ThreeApis, cluster: Cluster, tmp_path: Path
) -> None:
    """``alone`` reaches the brokers only through proxies: once the leader is cut off, only the
    proxy of the leader lets anything through."""
    topics = three_apis.topics
    leader = cluster.leader(topics["config"])
    pairs = [pair.split("=") for pair in OF_THE_THREE.split(",")]
    cuts = [threading.Event() for _ in pairs]
    proxies = [Proxy(listen, to, cut) for (listen, to), cut in zip(pairs, cuts, strict=True)]
    alone = Api("alone", topics, tmp_path)
    alone.bootstrap = ",".join(listen for listen, _ in pairs)
    try:
        alone.start()
        alone.wait_started()
        made = alone.http.post("/v2/rules", json=rule("before", "A"))
        assert made.status_code == 201, made.text
        wait(lambda: alone.http.get("/v2/ready").status_code == 200, "alone is ready")

        began = time.monotonic()
        for broker, cut in zip((1, 2, 3), cuts, strict=True):
            if broker != leader:
                cut.set()
        cluster.cut(leader)
        refused: list[httpx.Response | Exception] = []
        done = threading.Event()

        def changes_there() -> None:
            while not done.is_set():
                try:
                    refused.append(
                        alone.http.post("/v2/rules", json=rule(f"cut-{len(refused)}", "A"))
                    )
                except httpx.HTTPError as exc:  # a timeout of the client
                    refused.append(exc)

        sending = threading.Thread(target=changes_there, daemon=True)
        sending.start()
        try:
            wait(
                lambda: alone.http.get("/v2/ready").status_code == 503,
                "alone is not ready",
                UNREADY_S,
            )
            print(f"not ready after {time.monotonic() - began:.1f} s")
        finally:
            done.set()
            sending.join(60)
        print(f"{len(refused)} changes there: {refused}")
        for answer in refused:
            assert not isinstance(answer, httpx.Response) or answer.status_code >= 500, answer.text
        answer = alone.http.post("/v2/rules", json=rule("cut-last", "A"))
        assert (answer.status_code, _code(answer)) == (503, "not_ready"), answer.text

        # the others go on
        one, two = three_apis[0], three_apis[1]
        made = _until_done(one, lambda: one.http.post("/v2/rules", json=rule("after", "A")), 60)
        assert made.status_code == 201, _why_not(made, one, cluster, topics)
        seen = two.http.get("/v2/rules/after", headers={POSITION: made.headers[POSITION]})
        assert seen.status_code == 200
        wait(lambda: two.http.get("/v2/ready").status_code == 200, "the others are ready", 60)
    finally:
        for cut in cuts:
            cut.clear()
        cluster.heal_all()
        kill_all(alone)
        alone.http.close()
        for proxy in proxies:
            proxy.close()
    for rule_id in ("cut-last", *(f"cut-{i}" for i in range(len(refused)))):
        assert three_apis[1].http.get(f"/v2/rules/{rule_id}").status_code == 404


# -- a topic is deleted ----------------------------------------------------------------------


def _delete(three: ThreeApis, which: str) -> Callable[[int], None]:
    """Delete the topic after a change; a check that no change is accepted any more."""
    made = three[0].http.post("/v2/rules", json=rule("a", "A"))
    assert made.status_code == 201, made.text
    position = made.headers[POSITION]
    for api in three:
        assert api.http.get("/v2/rules/a", headers={POSITION: position}).status_code == 200
    three.topics.delete(which)

    def refused(n: int) -> None:
        for api in three:
            answer = api.http.post("/v2/rules", json=rule(f"b{n}", "B"))
            assert answer.status_code == 503, answer.text
            assert api.http.get("/v2/rules/a").status_code == 200

    return refused


@pytest.mark.parametrize("which", ["config", "rules"])
def test_topic_deleted(three_apis: ThreeApis, which: str) -> None:
    """No change is accepted, the topic is not created again, reads go on. After an operator made
    it again, still no change is made, until the instances are started again."""
    refused = _delete(three_apis, which)
    refused(0)
    assert not three_apis.topics.exists(which)
    three_apis.topics.create(which)
    refused(1)
    refused(2)
    if which == "rules":
        assert sw.committed_values(BOOTSTRAP, three_apis.topics["rules"]) == []
        for api in three_apis:
            # the rules reader of each instance notices it within seconds (two answers, 5 s apart)
            ready = api.http.get
            wait(lambda: ready("/v2/ready").status_code == 503, "not ready", 30)  # noqa: B023
            answer = api.http.post("/v2/rules", json=rule("c", "C"))
            assert (answer.status_code, _code(answer)) == (503, "not_ready"), answer.text
            said = api.logged  # by the thread that looks after the topics, once a second
            wait(lambda: "needs a restart of all API instances" in said(), "the log", 10)  # noqa: B023


# -- workers of 2.0 and 2.1 ------------------------------------------------------------------


def _old_code(tmp_path: Path) -> Path:
    named = os.environ.get("PATTERNSTUDIO_TEST_2_0")
    if named:
        return Path(named)
    done = subprocess.run(
        ["git", "archive", "--format=zip", OLD_TAG, "patternstudio"],
        cwd=REPO,
        capture_output=True,
        check=False,
    )
    if done.returncode:
        pytest.skip(f"no tag {OLD_TAG}: {done.stderr.decode(errors='replace').strip()}")
    where = tmp_path / "2.0"
    zipfile.ZipFile(io.BytesIO(done.stdout)).extractall(where)
    return where


def _worker(
    code: Path, name: str, topics: Topics, alerts: str, logs: Path
) -> subprocess.Popen[bytes]:
    command = [
        sys.executable, "-m", "patternstudio.runtime", "worker", "--bootstrap", BOOTSTRAP,
        "--events", f"{topics['events']}=default", "--rules-topic", topics["rules"],
        "--alerts-topic", alerts, "--group", f"{topics['group']}-{name}",
        "--state-dir", str(logs / f"state-{name}"), "--snapshot-every-ms", "500",
        "--consumer-config", "session.timeout.ms=6000", "--log-level", "INFO",
    ]  # fmt: skip
    env = {**os.environ, "PYTHONPATH": str(code)}
    flags = subprocess.CREATE_NEW_PROCESS_GROUP if sys.platform == "win32" else 0
    with (logs / f"{name}.log").open("wb") as out:
        return subprocess.Popen(
            command, stdout=out, stderr=subprocess.STDOUT, env=env, cwd=code, creationflags=flags
        )


class Alerts:
    """Which rule alerted for which event, by the field ``n`` of the events."""

    def __init__(self, topic: str) -> None:
        import confluent_kafka as ck

        self.consumer: Any = ck.Consumer(
            {
                "bootstrap.servers": BOOTSTRAP,
                "group.id": f"it-alerts-{uuid.uuid4().hex}",
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            }
        )
        self.consumer.subscribe([topic])
        self.seen: dict[int, set[str]] = {}

    def read(self, seconds: float) -> None:
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            message = self.consumer.poll(0.2)
            if message is None or message.error() or message.value() is None:
                continue
            alert = json.loads(message.value())
            for events in alert["events"].values():
                for event in events:
                    self.seen.setdefault(int(event["n"]), set()).add(alert["rule_id"])

    def close(self) -> None:
        self.consumer.close()


def test_workers_of_2_0_and_2_1_end_with_the_same_rules(
    three_apis: ThreeApis, tmp_path: Path
) -> None:
    topics = three_apis.topics
    old_code = _old_code(tmp_path)
    names = {"old": f"{topics['alerts']}-old", "new": f"{topics['alerts']}-new"}
    topics.names.update({"alerts-old": names["old"], "alerts-new": names["new"]})
    topics.create("alerts-old", "alerts-new")
    workers = [
        _worker(old_code, "old", topics, names["old"], tmp_path),
        _worker(REPO, "new", topics, names["new"], tmp_path),
    ]
    readers = {kind: Alerts(topic) for kind, topic in names.items()}
    try:
        apis = list(three_apis)
        position = 0

        def change(method: str, path: str, **kw: Any) -> None:
            nonlocal position
            api = random.choice(apis)
            answer = _until_done(api, lambda: api.http.request(method, path, **kw), 30)
            assert answer.status_code in (200, 201, 204), answer.text
            position = max(position, int(answer.headers[POSITION]))

        kinds = [f"T{i}" for i in range(8)]
        for i in range(8):
            change("POST", "/v2/rules", json=rule(f"r{i}", kinds[i]))
        for round_ in range(3):  # while the workers read
            change("PUT", "/v2/rules/r0", json=rule("r0", kinds[(round_ + 1) % 8]))
            change("POST", f"/v2/rules/r{1 + round_}/disable")
            change("POST", "/v2/rules/r1/enable")
        change("DELETE", "/v2/rules/r4")
        change("POST", "/v2/rules", json=rule("r4", "T7"))
        change("DELETE", "/v2/rules/r5")
        change("POST", "/v2/rules/r0/versions/1/restore")
        change("PUT", "/v2/rules/r6", json=rule("r6", "T1"), params={"expected_version": 1})

        enabled = _enabled_rules(three_apis[0], position)
        expected = {t: {r for r, d in enabled.items() if d["pattern"]["where"]["value"] == t}
                    for t in kinds}  # fmt: skip
        n = 0
        last: dict[str, dict[str, set[str]]] = {}

        def both_have_the_rules() -> bool:
            nonlocal n
            first = n
            events = []
            for t in kinds:
                n += 1
                events.append({"t": t, "k": f"k{n}", "n": n})
            sent = three_apis[1].http.post("/v2/events", json={"events": events})
            assert sent.status_code == 202, sent.text
            for kind, reader in readers.items():
                reader.read(3)
                last[kind] = {t: reader.seen.get(first + 1 + i, set()) for i, t in enumerate(kinds)}
            return all(found == expected for found in last.values())

        wait(both_have_the_rules, f"both workers have the rules: {expected}, {last}", 180)
        assert last["old"] == last["new"] == expected
        for worker in workers:
            assert worker.poll() is None, "a worker ended"
    finally:
        for worker in workers:
            worker.terminate()
            with suppress(subprocess.TimeoutExpired):
                worker.wait(60)
            if worker.poll() is None:
                worker.kill()
        for reader in readers.values():
            reader.close()
        with suppress(Exception):
            topics.delete("alerts-old", "alerts-new")

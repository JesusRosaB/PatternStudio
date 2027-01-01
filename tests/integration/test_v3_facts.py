"""Facts of the alerts topic and the consumer groups that 3.0 builds on (design 14: V2, V3, V6, V7).

A spike: each test asserts what Kafka and the 2.1 code really do, and the findings below say which way
the plan goes (design 14, "If not"). A test that fails later means that a fact has changed, and the
task that relies on it must be looked at again.

Run on the development PC (Windows 11, Docker Desktop), Kafka ``apache/kafka:3.8.0`` (the three
brokers of ``docker-compose.three.yml``; three nodes of ``docker-compose.ha.yml`` for V7), Python 3.12,
confluent-kafka 2.15.1, on 2026-12-31; all six passed::

    docker compose -f tests/integration/docker-compose.three.yml up -d
    python tests/integration/cluster.py
    PATTERNSTUDIO_CLUSTER=1 PATTERNSTUDIO_KAFKA=127.0.0.1:27092,127.0.0.1:27093,127.0.0.1:27094 \\
      PATTERNSTUDIO_HA=1 PATTERNSTUDIO_2_1_REF=v2.1 python -m pytest -m integration \\
      tests/integration/test_v3_facts.py

V3 builds the API image of 2.1.0 from ``git archive PATTERNSTUDIO_2_1_REF`` (default ``v2.1.0``) and runs
the SDK of that source. The tag did not exist yet when the spike ran: the commit of branch ``v2.1``
(de02ee8) stood in for it. ``scripts/upgrade_images.sh`` takes only a tag (``refs/tags/``), so the
fixture builds the image itself. V7 needs ``PATTERNSTUDIO_HA=1`` and the fixture ``ha_stack`` (images of
this tree). Names of topics, containers and images begin with ``PATTERNSTUDIO_V3_FACTS_PREFIX``.

Findings
--------

**V2 holds: go.** Workers key every alert by its ``match_id``, and librdkafka's default partitioner
(``consistent_random``: CRC32 of the key) puts every copy in the same partition, whichever worker
writes it: worker A emits and is killed before it commits, worker B takes over, replays the events and
emits the same ``match_id``s again, each in the partition of its first copy. A worker whose producer
had another partitioner would break it: with ``partitioner=random`` in ``KafkaSink`` (the mutation
of this spike) 25 of 40 ``match_id``s had copies in two partitions. It holds only while the alerts
topic keeps its number of partitions: after three partitions are added to the three, the copies of
some ``match_id``s land in another partition than their first copy (always that one or that one plus
three: the same CRC32 modulo six), ``test_copies_after_partitions_are_added_can_move``. So Task 24
keeps one dedup set per topic (the ruling on review focus 2): a copy in another partition is found
too (``patternstudio.runtime.dedup``).

**V6 holds once the worker writes the time: go, with a change in Task 24.** The alerts topic as
``deploy/ha/init.sh`` and ``docker-compose.runtime.yml`` make it keeps the producer's time
(``CreateTime``); Kafka 3.8 takes a time seven days in the past and 30 minutes in the future, and a
record written with ``timestamp=ts_ms`` comes back with ``(TIMESTAMP_CREATE_TIME, ts_ms)``. But the
worker of 2.1 (``KafkaSink.emit``) gave no time: its records carried the time of sending
(``emitted_at_ms``), not ``ts_ms``. Since Task 24 ``KafkaSink`` passes ``timestamp=match.ts_ms``, and
``test_alert_timestamp_is_its_ts_ms`` checks that. With the time
written, ``offsets_for_times(t - W)`` gives exactly the first offset whose ``ts_ms`` is at least
``t - W`` for 1000 alerts over 30 s with ``ts_ms`` out of order by up to 2 s, across several segments:
every offset before it holds an older alert, while later ones can still hold older alerts. The
fallback (read back a fixed count of 10 000 alerts per partition) is not needed. Not checked here: a
broker that limits times in the future (``log.message.timestamp.after.max.ms``, unlimited in 3.8);
the job ``integration-kafka4`` would show it.

**V3 holds: go.** The API of 2.1 (Kafka mode with its own SQLite file) takes a record with two
top-level fields it does not know and a header it does not know, and gives it on ``GET /v2/alerts``
exactly as written, the unknown fields too, plus the ``seq`` and ``cursor`` that it adds to every
alert: it passes alerts on and strips nothing. The SDK of 2.1 gives the same dicts. The console of 2.1
is served, and every alert has the fields that it reads (``ui/src/pages/AlertItem.tsx``:
``match_id``, ``rule_id``, ``rule_name``, ``severity`` as text, ``ts_ms``); it ignores the others. No
browser rendered the page: that needs the packages of the 2.1 ``ui``, which this run does not fetch.
Since 3.0 adds no field to alert records anyway (P23), the fallback (2.1-shaped alerts until the APIs
are 3.0) is not needed.

**V7 holds for the workers' credentials: go, with a choice for Task 36.** With the worker's user,
``describe_consumer_groups`` lists the three members of ``patternstudio-worker`` with their
``client.id``. Workers of today set none, so each shows librdkafka's default ``rdkafka``: a 3.0 worker
that sets ``client.id=patternstudio-worker/<version>`` can tell itself from older ones, which all say
``rdkafka``. The API's user may not describe that group (``GROUP_AUTHORIZATION_FAILED``, the ACLs of
``deploy/ha/init.sh``). So the guard of Task 36 runs in the workers, or init grants the API
``Describe`` on the group; only if neither is wanted does the fallback (a heartbeat record in the
config topic) apply. Task 36 took both (``patternstudio.runtime.tier_guard``): the workers set
``client.id=patternstudio-worker/<version>`` and look at their group, and ``deploy/ha/init.sh`` grants
the API ``Describe`` on ``patternstudio-worker``, so ``test_client_ids_are_visible_with_the_worker_acls``
now checks those two facts.
"""

from __future__ import annotations

import json
import os
import random
import subprocess
import sys
import time
import urllib.request
import uuid
from collections import defaultdict
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from tests.skips import skip_for

pytestmark = pytest.mark.integration

import confluent_kafka as ck
import confluent_kafka.admin as admin_mod
from cluster import NETWORK, REPLICAS, make_topics, wait_known

from patternstudio.engine.match import Match
from patternstudio.runtime.kafka import KafkaSink

BOOTSTRAP = os.environ.get("PATTERNSTUDIO_KAFKA", "")
REPO = Path(__file__).resolve().parents[2]
PREFIX = os.environ.get("PATTERNSTUDIO_V3_FACTS_PREFIX", "ps-v3-facts")
REF_2_1 = os.environ.get("PATTERNSTUDIO_2_1_REF", "v2.1.0")
IN_NETWORK = (
    "broker1:9092,broker2:9092,broker3:9092"  # the brokers as a container on NETWORK names them
)
DEADLINE_S = 180.0
ALERTS_PARTITIONS = 3  # of deploy/ha/init.sh and docker-compose.runtime.yml
WORKER_GROUP = "patternstudio-worker"  # of docker-compose.ha.yml and deploy/ha/init.sh


def _needs_kafka() -> None:
    if not BOOTSTRAP:
        skip_for("docker", "PATTERNSTUDIO_KAFKA is not set")


def _admin() -> Any:
    return admin_mod.AdminClient({"bootstrap.servers": BOOTSTRAP})


def _topics(run: str, specs: dict[str, tuple[int, dict[str, str]]]) -> dict[str, str]:
    names = {what: f"{PREFIX}-{run}-{what}" for what in specs}
    new = [
        admin_mod.NewTopic(names[w], num_partitions=p, replication_factor=REPLICAS, config=c)
        for w, (p, c) in specs.items()
    ]
    make_topics(_admin(), new)
    return names


def _delete(names: list[str]) -> None:
    admin = _admin()  # kept until the answers are there
    for name, future in admin.delete_topics(names).items():
        try:
            future.result(timeout=30)
        except Exception as exc:  # noqa: BLE001 - best-effort cleanup
            print(f"cleanup of {name} failed: {exc}")


class _Writer:
    """A producer that fails the test on any record that was not stored."""

    def __init__(self, **more: Any) -> None:
        self.producer = ck.Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all", **more})
        self.errors: list[str] = []

    def write(self, topic: str, key: str, value: str | bytes, **more: Any) -> None:
        def stored(err: Any, msg: Any) -> None:
            if err is not None:
                self.errors.append(str(err))

        self.producer.produce(topic, key=key, value=value, on_delivery=stored, **more)
        self.producer.poll(0)

    def done(self) -> None:
        assert self.producer.flush(30) == 0
        assert self.errors == []


def _read_all(topic: str, partitions: int, expected: int, limit_s: float = 60) -> list[Any]:
    """The records of every partition from the start, until there are ``expected`` or more."""
    consumer = ck.Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"{PREFIX}-reader-{uuid.uuid4().hex}",
            "enable.auto.commit": False,
            "isolation.level": "read_uncommitted",
        }
    )
    try:
        consumer.assign(
            [ck.TopicPartition(topic, p, ck.OFFSET_BEGINNING) for p in range(partitions)]
        )
        records: list[Any] = []
        deadline = time.monotonic() + limit_s
        while len(records) < expected:
            assert time.monotonic() < deadline, f"{len(records)} of {expected} records of {topic}"
            msg = consumer.poll(0.5)
            if msg is not None and not msg.error():
                records.append(msg)
        return records
    finally:
        consumer.close()


# ---------------------------------------------------------------------------------------------- V2


def _rule(rule_id: str, t: str) -> bytes:
    return json.dumps(
        {
            "ir_version": 3,
            "id": rule_id,
            "name": rule_id,
            "pattern": {
                "kind": "event",
                "where": {"kind": "cmp", "field": "t", "op": "==", "value": t},
            },
            "partition_by": ["k"],
        }
    ).encode()


def _worker(name: str, topics: dict[str, str], state: Path, logs: Path) -> subprocess.Popen[bytes]:
    """A worker of this tree that saves and commits only when it stops: killed, it commits nothing."""
    cmd = [
        sys.executable, "-m", "patternstudio.runtime", "worker",
        "--bootstrap", BOOTSTRAP,
        "--events", f"{topics['events']}=default",
        "--rules-topic", topics["rules"],
        "--alerts-topic", topics["alerts"],
        "--group", topics["group"],
        "--state-dir", str(state),
        "--snapshot-every-events", "1000000",
        "--snapshot-every-ms", "3600000",
        "--consumer-config", "session.timeout.ms=6000",
        "--consumer-config", "heartbeat.interval.ms=1000",
        "--log-level", "INFO",
    ]  # fmt: skip
    path = [str(REPO), *filter(None, [os.environ.get("PYTHONPATH")])]
    env = {**os.environ, "PYTHONPATH": os.pathsep.join(path)}
    flags = subprocess.CREATE_NEW_PROCESS_GROUP if sys.platform == "win32" else 0
    with (logs / f"{name}.log").open("wb") as out:
        return subprocess.Popen(
            cmd, stdout=out, stderr=subprocess.STDOUT, env=env, cwd=REPO, creationflags=flags
        )


def _stop(proc: subprocess.Popen[bytes]) -> None:
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=60)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=30)


def _copies(alerts: str, partitions: int, events: int, copies: int) -> dict[str, list[int]]:
    """The partitions of the alerts of each ``match_id``, once each has ``copies`` of them."""
    consumer = ck.Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"{PREFIX}-reader-{uuid.uuid4().hex}",
            "enable.auto.commit": False,
        }
    )
    found: dict[str, list[int]] = defaultdict(list)
    try:
        consumer.assign(
            [ck.TopicPartition(alerts, p, ck.OFFSET_BEGINNING) for p in range(partitions)]
        )
        deadline = time.monotonic() + DEADLINE_S
        while len(found) < events or min(len(p) for p in found.values()) < copies:
            assert time.monotonic() < deadline, f"{len(found)} match ids, copies {found}"
            msg = consumer.poll(0.5)
            if msg is None or msg.error():
                continue
            alert = json.loads(msg.value())
            assert msg.key().decode() == alert["match_id"]
            found[alert["match_id"]].append(msg.partition())
        return found
    finally:
        consumer.close()


def _takeover(tmp_path: Path, added: int) -> dict[str, list[int]]:
    """Worker A emits one alert per event and is killed before it commits; ``added`` partitions are
    added to the alerts topic; worker B takes over and emits them all again."""
    _needs_kafka()
    run = uuid.uuid4().hex[:8]
    topics = _topics(
        run,
        {
            "events": (3, {}),
            "rules": (1, {"cleanup.policy": "compact"}),
            "alerts": (ALERTS_PARTITIONS, {"cleanup.policy": "delete"}),
        },
    )
    topics["group"] = f"{PREFIX}-{run}-group"
    events = 40
    writer = _Writer()
    procs: list[subprocess.Popen[bytes]] = []
    try:
        writer.write(topics["rules"], "a", _rule("a", "A"))
        for i in range(events):
            writer.write(topics["events"], f"k{i}", json.dumps({"t": "A", "k": f"k{i}", "n": i}))
        writer.done()
        procs.append(_worker("a", topics, tmp_path / "state-a", tmp_path))
        first = _copies(topics["alerts"], ALERTS_PARTITIONS, events, 1)
        procs[0].kill()  # no checkpoint, so no commit
        procs[0].wait(timeout=30)
        partitions = ALERTS_PARTITIONS
        if added:
            partitions += added
            admin = _admin()
            created = admin.create_partitions(
                [admin_mod.NewPartitions(topics["alerts"], partitions)]
            )
            for future in created.values():
                future.result(timeout=30)
            wait_known({topics["alerts"]: partitions})
        procs.append(_worker("b", topics, tmp_path / "state-b", tmp_path))
        both = _copies(topics["alerts"], partitions, events, 2)
        assert set(first) == set(both)
        return both
    finally:
        for proc in procs:
            _stop(proc)
        _delete([topics["events"], topics["rules"], topics["alerts"]])


def test_copies_of_a_match_id_share_a_partition(cluster: Any, tmp_path: Path) -> None:
    """V2: worker A emits, is killed before its commit, B takes over and emits again."""
    copies = _takeover(tmp_path, added=0)
    assert all(len(p) >= 2 for p in copies.values())
    spread = {m: sorted(set(p)) for m, p in copies.items() if len(set(p)) > 1}
    assert spread == {}
    assert len({p[0] for p in copies.values()}) > 1  # the alerts did use several partitions


def test_copies_after_partitions_are_added_can_move(cluster: Any, tmp_path: Path) -> None:
    """V2 with partitions added to the alerts topic between the two copies: some move."""
    copies = _takeover(tmp_path, added=ALERTS_PARTITIONS)
    moved = [m for m, p in copies.items() if len(set(p)) > 1]
    assert moved, "every copy stayed in the partition of its first copy"
    # the CRC32 of a key modulo 6 is that modulo 3, or 3 more
    assert all(len({q % ALERTS_PARTITIONS for q in p}) == 1 for p in copies.values())


# ---------------------------------------------------------------------------------------------- V6


def _match(ts_ms: int, n: int) -> Match:
    return Match(
        rule_id="r",
        rule_name="r",
        severity="warning",
        ts_ms=ts_ms,
        partition_key=(f"s{n}",),
        events={"_": [{"n": n}]},
        details={},
        event_ts={"_": [ts_ms]},
        event_ids=(f"api:x:{n}",),
    )


def test_alert_timestamp_is_its_ts_ms(cluster: Any) -> None:
    """V6, P3: the alerts topic keeps the time that the producer gives, and the worker gives
    ``ts_ms`` since Task 24 (2.1 gave none: its records had the time of sending)."""
    _needs_kafka()
    topics = _topics(
        uuid.uuid4().hex[:8], {"alerts": (ALERTS_PARTITIONS, {"cleanup.policy": "delete"})}
    )
    alerts = topics["alerts"]
    now = int(time.time() * 1000)
    times = [now - 7 * 86_400_000, now - 3_600_000, now, now + 30 * 60_000]
    try:
        writer = _Writer()
        for n, ts_ms in enumerate(times):  # as P3 wants it
            match = _match(ts_ms, n)
            value = json.dumps({"match_id": match.match_id, "ts_ms": ts_ms, "how": "timestamp"})
            writer.write(alerts, match.match_id, value, timestamp=ts_ms)
        writer.done()
        sink = KafkaSink(BOOTSTRAP, alerts)  # as the worker writes
        for n, ts_ms in enumerate(times, start=len(times)):
            sink.emit(_match(ts_ms, n))
        sink.flush()
        records = _read_all(alerts, ALERTS_PARTITIONS, 2 * len(times))
        given = [(r, json.loads(r.value())) for r in records]
        with_time = [(r, a) for r, a in given if a.get("how") == "timestamp"]
        by_sink = [(r, a) for r, a in given if "how" not in a]
        assert sorted(a["ts_ms"] for _, a in with_time) == sorted(times)
        for r, alert in with_time:
            assert r.timestamp() == (ck.TIMESTAMP_CREATE_TIME, alert["ts_ms"])
        assert len(by_sink) == len(times)
        for r, alert in by_sink:
            assert r.timestamp() == (ck.TIMESTAMP_CREATE_TIME, alert["ts_ms"])
    finally:
        _delete([alerts])


def test_offsets_for_times_finds_the_start_of_w(cluster: Any) -> None:
    """V6: 1000 alerts over 30 s, ``ts_ms`` out of order by up to 2 s, written with
    ``timestamp=ts_ms``; the first offset of each window is the first one at or after its start."""
    _needs_kafka()
    # small segments, so that the search goes through several of them and their time indexes
    config = {"cleanup.policy": "delete", "segment.bytes": "16384"}
    topics = _topics(uuid.uuid4().hex[:8], {"alerts": (ALERTS_PARTITIONS, config)})
    alerts = topics["alerts"]
    chance = random.Random(6)
    base = int(time.time() * 1000) - 600_000
    count = 1000
    try:
        # batches of a few records, far below the size of a segment
        writer = _Writer(**{"linger.ms": 20, "batch.size": 4096})
        for i in range(count):
            ts_ms = base + i * 30 - chance.randint(0, 2000)  # 30 s in all
            match = _match(ts_ms, i)
            value = json.dumps({"match_id": match.match_id, "ts_ms": ts_ms, "pad": "x" * 150})
            writer.write(alerts, match.match_id, value, timestamp=ts_ms)
        writer.done()
        logs: dict[int, list[tuple[int, int]]] = defaultdict(list)
        for r in _read_all(alerts, ALERTS_PARTITIONS, count):
            logs[r.partition()].append((r.offset(), json.loads(r.value())["ts_ms"]))
        assert len(logs) == ALERTS_PARTITIONS
        consumer = ck.Consumer(
            {"bootstrap.servers": BOOTSTRAP, "group.id": f"{PREFIX}-{uuid.uuid4().hex}"}
        )
        try:
            wrong = []
            for partition, log in logs.items():
                log.sort()
                newest = max(ts for _, ts in log)
                windows = [0, 1, 500, 1999, 2000, 2001, 5000, 15_000, 29_000, 32_000, 40_000]
                starts = [newest - w for w in windows] + [ts for _, ts in chance.sample(log, 60)]
                end = log[-1][0] + 1
                for start in starts:
                    [found] = consumer.offsets_for_times(
                        [ck.TopicPartition(alerts, partition, start)], timeout=10
                    )
                    first = min((o for o, ts in log if ts >= start), default=end)
                    # -1: no record at or after the time; the end of the partition for a consumer
                    got = end if found.offset == -1 else found.offset
                    if got != first:
                        wrong.append((partition, start, got, first))
                    # every alert before the offset is older than the start of the window
                    assert all(ts < start for o, ts in log if o < got)
            assert wrong == []
        finally:
            consumer.close()
    finally:
        _delete([alerts])


# ---------------------------------------------------------------------------------------------- V3

TOKEN = "v3-facts-token-0123456789abcdef"  # only for the API of the test, on 127.0.0.1
API_PORT = 28480  # of 127.0.0.1, below the ports of outgoing connections (tests/unit/test_three_brokers.py)

# The SDK of 2.1, from its own source: run with that source first on the path, in a process of its own.
SDK_2_1 = """
import json, sys, time
import patternstudio
from patternstudio.sdk import Client
base, token, *wanted = sys.argv[1:]
with Client(base, token) as client:
    until = time.monotonic() + 60
    while time.monotonic() < until:
        alerts = [a for a in client.alerts(limit=500)["alerts"] if a["match_id"] in wanted]
        if len(alerts) == len(wanted):
            break
        time.sleep(0.5)
print("said:", json.dumps({"version": patternstudio.__version__, "file": patternstudio.__file__,
                           "alerts": alerts}))
"""


def _docker(*args: str, limit_s: float = 900) -> str:
    done = subprocess.run(
        ["docker", *args],
        capture_output=True,
        check=False,
        encoding="utf-8",
        errors="replace",
        timeout=limit_s,
    )
    if done.returncode:
        raise RuntimeError(f"docker {args[0]}: {done.stderr.strip()[-3000:]}")
    return done.stdout


def _source_2_1(directory: Path) -> Path:
    """The files of ``REF_2_1`` that the API image and the SDK need, from ``git archive``."""
    files = [".dockerignore", "Dockerfile.api", "pyproject.toml", "README.md", "LICENSE"]
    archive = subprocess.run(
        ["git", "-C", str(REPO), "archive", REF_2_1, *files, "patternstudio"],
        capture_output=True,
        check=False,
    )
    if archive.returncode:
        pytest.fail(
            f"no {REF_2_1} in this repository: {archive.stderr.decode().strip()}: git fetch --tags"
        )
    (directory / "source").mkdir()
    (directory / "source.tar").write_bytes(archive.stdout)
    subprocess.run(["tar", "-x", "-f", "source.tar", "-C", "source"], cwd=directory, check=True)
    return directory / "source"


def _image_2_1(source: Path) -> tuple[str, bool]:
    """The API image of 2.1.0, built from ``source`` unless it is there; ``True`` if built now."""
    image = f"{PREFIX}-api:2.1.0"
    present = subprocess.run(
        ["docker", "image", "inspect", image], capture_output=True, check=False
    )
    if present.returncode == 0:
        return image, False
    _docker("build", "-q", "-t", image, "-f", str(source / "Dockerfile.api"), str(source))
    return image, True


def _get(path: str) -> Any:
    request = urllib.request.Request(
        f"http://127.0.0.1:{API_PORT}{path}", headers={"Authorization": f"Bearer {TOKEN}"}
    )
    with urllib.request.urlopen(request, timeout=10) as answer:
        return answer.read().decode()


@pytest.fixture
def stack_2_1_0(cluster: Any, tmp_path: Path) -> Iterator[dict[str, str]]:
    """The API of 2.1.0 in Kafka mode (its own SQLite file) on the three brokers, and the source of
    2.1.0 for its SDK."""
    _needs_kafka()
    run = uuid.uuid4().hex[:8]
    source = _source_2_1(tmp_path)
    image, built = _image_2_1(source)
    topics = _topics(
        run,
        {
            "events": (3, {"message.timestamp.type": "LogAppendTime"}),
            "rules": (1, {"cleanup.policy": "compact"}),
            "alerts": (ALERTS_PARTITIONS, {"cleanup.policy": "delete"}),
        },
    )
    name = f"{PREFIX}-api-{run}"
    try:
        # on the network of the brokers, which reaches nothing else, and the one of the clients
        _docker(
            *("create", "--name", name, "--network", NETWORK, "-p", f"127.0.0.1:{API_PORT}:8000"),
            *("-e", f"PATTERNSTUDIO_API_TOKENS={TOKEN}", image, "serve", "--host=0.0.0.0"),
            *("--port=8000", "--db=/data/rules.db", f"--bootstrap={IN_NETWORK}"),
            f"--shared-events-topic={topics['events']}=default",
            *(f"--rules-topic={topics['rules']}", f"--alerts-topic={topics['alerts']}"),
        )
        _docker("network", "connect", NETWORK.replace("_brokers", "_clients"), name)
        _docker("start", name)
        deadline = time.monotonic() + DEADLINE_S
        while True:
            try:
                _get("/v2/ready")
                break
            except OSError:
                assert time.monotonic() < deadline, _docker("logs", "--tail", "40", name)
                time.sleep(1)
        yield {"container": name, "source": str(source), **topics}
    finally:
        subprocess.run(["docker", "rm", "-f", "-v", name], capture_output=True, check=False)
        _delete(list(topics.values()))
        if built:
            subprocess.run(["docker", "image", "rm", image], capture_output=True, check=False)


def _alert(match_id: str, **more: Any) -> dict[str, Any]:
    return {
        "match_id": match_id,
        "rule_id": "hot",
        "rule_name": "Too hot",
        "severity": "warning",
        "ts_ms": 1_700_000_000_000,
        "emitted_at_ms": 1_700_000_000_500,
        "partition_key": ["s1"],
        "events": {"_": [{"temperature": 90, "sensor_id": "s1"}]},
        "event_ts": {"_": [1_700_000_000_000]},
        "event_ids": ["api:x:1"],
        "details": {},
        **more,
    }


def test_2_1_readers_ignore_new_fields(stack_2_1_0: dict[str, str]) -> None:
    """V3: the API image of 2.1.0 and its SDK and console read a record with two unknown top-level
    fields and an unknown header, beside one as 2.1 writes it."""
    new = _alert(f"m-new-{uuid.uuid4().hex[:6]}", dedup_window_ms=900_000, origin={"tier": "3.0"})
    old = _alert(f"m-old-{uuid.uuid4().hex[:6]}")
    writer = _Writer()
    headers = [("patternstudio-3-unknown", b"x")]
    writer.write(stack_2_1_0["alerts"], new["match_id"], json.dumps(new), headers=headers)
    writer.write(stack_2_1_0["alerts"], old["match_id"], json.dumps(old))
    writer.done()
    wanted = {new["match_id"], old["match_id"]}
    deadline = time.monotonic() + 60
    while {a["match_id"] for a in json.loads(_get("/v2/alerts?limit=500"))["alerts"]} < wanted:
        assert time.monotonic() < deadline, "the API of 2.1 gives not both alerts"
        time.sleep(0.5)
    api = {a["match_id"]: a for a in json.loads(_get("/v2/alerts?limit=500"))["alerts"]}
    # passed on as they are, the unknown fields too, with the place that the API adds
    added = {"seq", "cursor"}
    assert {k: v for k, v in api[new["match_id"]].items() if k not in added} == new
    assert {k: v for k, v in api[old["match_id"]].items() if k not in added} == old
    assert set(api[new["match_id"]]) - set(new) == added
    source = stack_2_1_0["source"]
    sdk = subprocess.run(
        [sys.executable, "-c", SDK_2_1, f"http://127.0.0.1:{API_PORT}", TOKEN, *sorted(wanted)],
        capture_output=True,
        check=False,
        encoding="utf-8",
        cwd=source,
        env={**os.environ, "PYTHONPATH": source},
        timeout=120,
    )
    [line] = [x for x in sdk.stdout.splitlines() if x.startswith("said: ")] or [sdk.stderr]
    said = json.loads(line.removeprefix("said: "))
    assert said["version"] == "2.1.0" and Path(said["file"]).is_relative_to(source), said
    by_sdk = {a["match_id"]: a for a in said["alerts"]}
    assert by_sdk == {m: api[m] for m in wanted}
    assert by_sdk[new["match_id"]]["match_id"] == new["match_id"]
    # what the console of 2.1 reads of an alert (ui/src/pages/AlertItem.tsx), and its page
    for alert in by_sdk.values():
        texts = ("match_id", "rule_id", "rule_name", "severity")
        assert all(isinstance(alert[k], str) for k in texts)
        assert type(alert["ts_ms"]) is int
    assert '<div id="root"' in _get("/")


# ---------------------------------------------------------------------------------------------- V7

DESCRIBE = """
import json, sys, time
from confluent_kafka.admin import AdminClient
from patternstudio.runtime.kafka_config import connection_config
group, members = sys.argv[1], int(sys.argv[2])
admin = AdminClient({**connection_config(), "bootstrap.servers": "BOOTSTRAP"})
until, said = time.monotonic() + 90, None
while time.monotonic() < until:
    try:
        found = admin.describe_consumer_groups([group])[group].result(30)
    except Exception as exc:
        said = {"error": exc.args[0].name() if exc.args and hasattr(exc.args[0], "name") else repr(exc)}
        if said["error"] != "COORDINATOR_NOT_AVAILABLE":
            break
    else:
        said = {"state": str(found.state), "client_ids": sorted(m.client_id for m in found.members)}
        if len(found.members) >= members:
            break
    time.sleep(1)
print("said:", json.dumps(said))
"""


@pytest.fixture
def workers(request: pytest.FixtureRequest) -> Any:
    """The three nodes of ``ha_stack`` (``ha.HaStack``); only with ``PATTERNSTUDIO_HA=1``."""
    if os.environ.get("PATTERNSTUDIO_HA") != "1":
        skip_for("docker", "PATTERNSTUDIO_HA is not 1")
    return request.getfixturevalue("ha_stack")


def test_client_ids_are_visible_with_the_worker_acls(workers: Any) -> None:
    """V7: the members of the workers' group with their ``client.id``, as the worker sees them."""
    from ha import BOOTSTRAP as HA_BOOTSTRAP

    from patternstudio.runtime.tier_guard import WORKER, client_id

    code = DESCRIBE.replace("BOOTSTRAP", HA_BOOTSTRAP)
    as_worker = json.loads(workers.run(code, WORKER_GROUP, "3", user="worker"))
    assert as_worker.get("client_ids") == [client_id(WORKER)] * 3, as_worker  # 2.1: "rdkafka"
    as_api = json.loads(workers.run(code, WORKER_GROUP, "3", user="api"))
    assert as_api.get("client_ids") == as_worker["client_ids"], as_api  # 2.1: refused

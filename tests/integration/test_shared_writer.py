"""Writers that share one ``transactional.id``, against a real broker: the proofs for 6.3 of the design.

Skipped unless ``PATTERNSTUDIO_KAFKA`` names a bootstrap server. ``test_forgotten_id`` needs a broker
that forgets ids after 10 s: it starts one with docker, or takes ``PATTERNSTUDIO_KAFKA_FORGETFUL``.

Seen on 2026-12-28 with confluent-kafka (and librdkafka) 2.15.1 and 2.4.0, and one broker,
``apache/kafka:3.8.0`` on amd64. A is the older writer, B the newer one.

**V8, fencing: holds.** Whatever step A had reached, B's ``init_transactions`` ends A's transaction,
and no record of it is ever visible, in either topic. What A's calls answer:

==========================================  ==================================================
Call of A after B's ``init_transactions``   Error (flags)
==========================================  ==================================================
flush, for the first record                 ``_FENCED`` (fatal), raised; the report is lost
produce, after that                         ``_FATAL`` (no flag, ``fatal()`` is false as well)
commit, abort, begin, init                  ``_FENCED`` (fatal), every time
==========================================  ==================================================

* A fatal error stays: a fenced producer never works again. It has to be replaced.
* The same happens to a writer that needed more than ``transaction.timeout.ms``, also when no other
  writer came: ``_FENCED``.
* **A failed commit does not say "not applied", not even with ``FENCED``.** In these tests every commit
  that answered ``FENCED`` was absent, but no response was lost here. If the broker commits, the
  response is lost, and another writer comes before the client asks again, the client hears that it is
  fenced although its change is there (by the protocol; not measured). So after ANY failed commit,
  ``FENCED`` included, the writer must make a new producer, read up to a new barrier and look for its
  operation id (Task 26).
* A commit that answered "ok" was always visible. After a timeout, or when A was killed inside the
  commit, the change may be there or not; ``init_transactions`` of the next writer settles it, and a
  read up to its barrier gives the final answer.
* ``_STATE`` from a second ``commit_transaction`` is no answer about the first.

**V8, forgotten id: holds with one more code.** The client does not notice until A writes. Then the
record fails with ``_PURGE_QUEUE``, the next ones with ``_STATE``, and only the commit tells the reason:
``INVALID_PRODUCER_ID_MAPPING`` (``txn_requires_abort``, not fatal). ``abort_transaction`` then asks for a
new producer id. If B has come in the meantime, it answers ``_FENCED``. If nobody has, A is the newest
writer, as a new producer would be, and can write again.

**V3, end behind transaction markers: holds.** The end-of-partition event reports the position behind
the last marker, after commits and aborts. This is the end that ``KafkaProbe`` gets. With an open
transaction whose first record is the barrier, it reports the offset of the barrier.

**V2, default isolation: holds.** A consumer without ``isolation.level`` reads ``read_committed``.

Seen by hand or now and then, and not asserted by a test:

* A commit that meets B's init answers ``UNKNOWN`` (``txn_requires_abort``, not fatal) in 0 to 2 of 200
  races. The log of the broker had an IllegalStateException then ("pending state PrepareEpochFence").
  The race test prints it, and fails if such a change is visible or if A can write afterwards.
* The client raises a fatal error from inside ``flush()`` or ``poll()``, with or without ``error_cb``.
  A delivery callback that runs in the same call can fail with a ``SystemError`` and lose its report
  (``shared_writer.write``). Such a lost report had ``INVALID_PRODUCER_EPOCH``.
* The broker ended the transaction of a slow writer 15 and 16 s after its begin, with a timeout of
  10 s; ``test_a_writer_that_was_too_slow`` prints the time.

``UNKNOWN_PRODUCER_ID`` and ``PRODUCER_FENCED`` were never seen. They are in ``FENCED`` as a precaution.

Not covered:

* more than one broker, brokers that fail, and answers lost in the network (Tasks 3 and 32);
* compaction: the config topic is compacted by its setting, but no test waits until it has happened;
* the real expiry times. A partition forgets a producer id after 1 day, the coordinator forgets a
  transactional id after 7 (defaults of Kafka). ``test_forgotten_id`` gives both 10 s, so the days
  between, when only the producer id is forgotten, are not tested;
* arm64.
"""

from __future__ import annotations

import os
import random
import shutil
import subprocess
import sys
import threading
import time
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

pytestmark = pytest.mark.integration

BOOTSTRAP = os.environ.get("PATTERNSTUDIO_KAFKA", "")
if not BOOTSTRAP:
    pytest.skip("PATTERNSTUDIO_KAFKA is not set", allow_module_level=True)
ck: Any = pytest.importorskip("confluent_kafka")
admin_mod: Any = pytest.importorskip("confluent_kafka.admin")

import shared_writer as sw
from cluster import REPLICAS, make_topics
from shared_writer import BARRIER, CALL_S, Call, attempt, must_write, open_writer, write

E = ck.KafkaError
FENCED = {  # codes that say: this producer is not the newest writer
    E._FENCED,
    E.PRODUCER_FENCED,
    E.INVALID_PRODUCER_EPOCH,
    E.INVALID_PRODUCER_ID_MAPPING,
    E.UNKNOWN_PRODUCER_ID,
}
IMAGE = (
    os.environ.get("KAFKA_IMAGE")
    or "apache/kafka:3.8.0@sha256:c89f315cff967322c5d2021434b32271393cb193aa7ec1d43e97341924e57069"
)


class _Topics:
    """A compacted config topic, a plain rules topic, and the id of their writers."""

    def __init__(self, bootstrap: str, replicas: int) -> None:
        run = uuid.uuid4().hex[:8]
        self.bootstrap = bootstrap
        self.config, self.rules = f"ps-sw-config-{run}", f"ps-sw-rules-{run}"
        self.txn_id = f"{self.config}-writer"
        self.admin = admin_mod.AdminClient({"bootstrap.servers": bootstrap})
        compacted = {"cleanup.policy": "compact"}
        new = [
            admin_mod.NewTopic(self.config, 1, replicas, config=compacted),
            admin_mod.NewTopic(self.rules, 1, replicas),
        ]
        make_topics(self.admin, new)

    def delete(self) -> None:
        for future in self.admin.delete_topics([self.config, self.rules]).values():
            try:
                future.result(timeout=30)
            except ck.KafkaException as exc:
                print(f"topic cleanup failed: {exc}")

    def open_writer(self) -> Any:
        return open_writer(self.bootstrap, self.txn_id)

    def values(self, topic: str) -> list[str]:
        return sw.committed_values(self.bootstrap, topic)

    def committed(self) -> tuple[list[str], list[str]]:
        return self.values(self.config), self.values(self.rules)

    def change(self, producer: Any, value: str) -> None:
        """One whole change, as in 6.3 of the design."""
        producer.begin_transaction()
        self.write_change(producer, value)
        producer.commit_transaction(CALL_S)

    def write_change(self, producer: Any, value: str) -> None:
        for topic, key, record in self.steps(value):
            must_write(producer, topic, key, record)

    def steps(self, value: str) -> list[tuple[str, bytes, bytes]]:
        return [
            (self.config, BARRIER, b""),
            (self.rules, b"r", value.encode()),
            (self.config, b"r", value.encode()),
        ]


@pytest.fixture
def topics() -> Iterator[_Topics]:
    made = _Topics(BOOTSTRAP, REPLICAS)
    yield made
    made.delete()


def _resume_and_commit(topics: _Topics, a: Any, written: int) -> list[Call]:
    """The rest of A's change, whatever the calls answer, and then the commit."""
    calls = [write(a, topic, key, value)[0] for topic, key, value in topics.steps("a")[written:]]
    return [*calls, attempt("commit", a.commit_transaction, CALL_S)]


def _come_back(topics: _Topics, a: Any) -> list[Call]:
    """A tries a whole new change with the producer it has."""
    return [
        attempt("abort", a.abort_transaction, CALL_S),
        attempt("begin", a.begin_transaction),
        write(a, topics.config, b"r", b"a")[0],
        attempt("commit", a.commit_transaction, CALL_S),
    ]


ENDED = (E._FENCED, True, False)  # code, fatal(), txn_requires_abort()
DEAD = (E._FATAL, False, False)
UNKNOWN_ID = (E.INVALID_PRODUCER_ID_MAPPING, False, True)
OK = (None, False, False)


def _flags(calls: list[Call]) -> list[tuple[int | None, bool, bool]]:
    return [(call.code, call.fatal, call.abortable) for call in calls]


def _show(title: str, calls: list[Call]) -> None:
    for call in calls:
        print(title, *call)


@pytest.mark.parametrize("b_is", ["open", "committed"])
@pytest.mark.parametrize("stop_after", ["begin", "barrier", "rule", "config"])
def test_newer_writer_ends_the_older(topics: _Topics, stop_after: str, b_is: str) -> None:
    written = ["begin", "barrier", "rule", "config"].index(stop_after)
    a = topics.open_writer()
    a.begin_transaction()
    for topic, key, value in topics.steps("a")[:written]:
        must_write(a, topic, key, value)

    b = topics.open_writer()
    b.begin_transaction()
    topics.write_change(b, "b")
    if b_is == "committed":
        b.commit_transaction(CALL_S)
    calls = _resume_and_commit(topics, a, written)
    if b_is == "open":
        b.commit_transaction(CALL_S)

    _show(f"{stop_after}/{b_is}", calls)
    # the first call, a flush() or the commit, hears of B; produce() has an error of its own after that
    assert _flags(calls) == [ENDED, *[DEAD] * (len(calls) - 2), ENDED][-len(calls) :]
    assert topics.committed() == (["b"], ["b"])


@pytest.mark.parametrize("ended_by", ["writer", "timeout and writer", "timeout, error and writer"])
def test_a_fenced_writer_cannot_come_back_by_itself(topics: _Topics, ended_by: str) -> None:
    a = topics.open_writer()
    a.begin_transaction()
    topics.write_change(a, "a")
    if ended_by != "writer":
        # the broker aborts the transaction by itself, with an epoch of its own
        sw.wait_until_settled(BOOTSTRAP, topics.config)
    if "error" in ended_by:  # A hears of the timeout before there is a newer writer
        assert _flags([attempt("first commit", a.commit_transaction, CALL_S)]) == [ENDED]
    b = topics.open_writer()
    topics.change(b, "b")

    attempts = [_come_back(topics, a) for _ in range(20)]
    for calls in attempts[:2]:
        _show(ended_by, calls)
    for calls in attempts:
        assert _flags(calls) == [ENDED, ENDED, DEAD, ENDED]
    assert _flags([attempt("init", a.init_transactions, CALL_S)]) == [ENDED]
    assert topics.committed() == (["b"], ["b"])
    topics.change(b, "b2")  # and the newer writer never noticed
    assert topics.committed() == (["b", "b2"], ["b", "b2"])


def test_a_writer_that_was_too_slow(topics: _Topics) -> None:
    """The broker aborted A's transaction after ``transaction.timeout.ms``; nobody else came."""
    a = topics.open_writer()
    a.begin_transaction()
    began = time.monotonic()
    topics.write_change(a, "a")
    sw.wait_until_settled(BOOTSTRAP, topics.config)
    print(f"aborted by the broker after {time.monotonic() - began:.1f} s")
    calls = [attempt("commit", a.commit_transaction, CALL_S), *_come_back(topics, a)]
    _show("too slow", calls)
    assert _flags(calls) == [ENDED, ENDED, ENDED, DEAD, ENDED]
    topics.change(topics.open_writer(), "b")
    assert topics.values(topics.rules) == ["b"]


def test_commit_racing_with_init(topics: _Topics) -> None:
    told: list[bool | None] = []
    odd: set[Call] = set()
    delay = 0.0  # of A's commit; follows the edge between "A is first" and "B is first"
    a = topics.open_writer()
    for n in range(200):
        a.begin_transaction()
        topics.write_change(a, f"a{n}")
        b = sw.new_producer(BOOTSTRAP, topics.txn_id)
        b.list_topics(topics.config, timeout=CALL_S)  # connected
        start = threading.Barrier(2)
        failed: list[Exception] = []

        def init(b: Any = b, start: Any = start, failed: Any = failed) -> None:
            start.wait()
            try:
                b.init_transactions(CALL_S)
            except ck.KafkaException as exc:
                failed.append(exc)

        thread = threading.Thread(target=init)
        thread.start()
        start.wait()
        time.sleep(delay)
        call = attempt("commit", a.commit_transaction, CALL_S)
        thread.join()
        assert not failed
        ok = True if call.code is None else False if call.code in FENCED else None
        told.append(ok)
        if not ok:
            odd.add(call)
            # nor does it help A to try again; b would notice in the next round
            assert _come_back(topics, a)[-1].code is not None
        step = random.Random(n).uniform(0, 0.004)
        delay = max(0.0, delay + step if ok else delay - step)
        a = b
    _show("race", sorted(odd))
    seen = [set(values) for values in topics.committed()]
    assert seen[0] == seen[1]  # a change is whole or absent
    rounds = [(ok, f"a{n}" in seen[0]) for n, ok in enumerate(told)]
    print({pair: rounds.count(pair) for pair in set(rounds)})
    assert all((ok is True) == visible for ok, visible in rounds)
    assert {True, False} <= set(told), "the race always had the same winner"


def _next_writer_looks(topics: _Topics) -> tuple[list[str], Any]:
    """Steps 1 to 3 of a change: what the next writer knows when it decides."""
    b = topics.open_writer()
    b.begin_transaction()
    barrier = must_write(b, topics.config, BARRIER, b"")
    records, _ = sw.read_all(BOOTSTRAP, topics.config, "read_committed", upto=barrier)
    return [value.decode() for key, value in records if key != BARRIER], b


def test_unknown_commit_is_settled_by_the_next_writer(topics: _Topics) -> None:
    """A is killed around its commit; what it printed says how far it had come."""
    delay = 0.0
    seen: list[tuple[str, bool]] = []
    for n in range(40):
        value = f"a{n}"
        command = [sys.executable, str(Path(sw.__file__)), BOOTSTRAP, topics.txn_id]
        a = subprocess.Popen(
            [*command, topics.config, topics.rules, value], stdout=subprocess.PIPE, text=True
        )
        assert a.stdout is not None
        try:
            assert a.stdout.readline().strip() == "ready"
            time.sleep(max(0.0, sw.HOLD_S + delay))
        finally:
            a.kill()
            a.wait(CALL_S)
            printed = a.stdout.read().split()
            a.stdout.close()
        reached = printed[-1] if printed else "ready"
        first_read, b = _next_writer_looks(topics)
        must_write(b, topics.config, b"b", f"b{n}".encode())
        b.commit_transaction(CALL_S)
        second_read, rules = topics.committed()
        assert second_read == [*first_read, f"b{n}"]
        assert (value in first_read) == (value in rules)
        visible = value in first_read
        seen.append((reached, visible))
        step = random.Random(n).uniform(0, 0.008)
        too_late = reached == "returned" or (reached == "started" and visible)
        delay += -step if too_late else step
    print({outcome: seen.count(outcome) for outcome in sorted(set(seen))})
    assert ("ready", True) not in seen and ("returned", False) not in seen
    assert any(reached == "started" for reached, _ in seen), "no kill came inside the commit"
    assert {True, False} == {visible for _, visible in seen}


def _given_up(seen: list[tuple[str, str, bool]]) -> set[bool]:
    return {visible for first, _, visible in seen if first == "_TIMED_OUT"}


def test_commit_without_an_answer_is_settled_by_the_next_writer(topics: _Topics) -> None:
    """A gives up waiting for its commit, but its client goes on with it.

    The client flushes the records first and sends the commit request only then. A commit given up
    before the request left, in the flush for example, is left out when B comes; one given up after
    it is applied. Which of them a timeout of some milliseconds meets depends on the machine. The
    timeout moves towards the one of the three ends (left out, applied without an answer, "ok")
    that came least so far, until each has come; a timeout that only followed the edge between
    "given up" and "answered" (until 2026-12-31) fell in the flush every time on a slow runner,
    and the test saw only changes that were left out."""
    seen: list[tuple[str, str, bool]] = []
    ends = [0, 0, 0]  # left out, applied without an answer, "ok": in the order of the timeout
    timeout_ms, scale, last = 0.0, 1.0, 0
    for n in range(200):
        if n >= 40 and min(ends) > 0:
            break
        value = f"a{n}"
        a = topics.open_writer()
        a.begin_transaction()
        topics.write_change(a, value)
        sw.fill(a, topics.rules)
        first = attempt("commit", a.commit_transaction, timeout_ms / 1000)
        first_read, b = _next_writer_looks(topics)
        end = 2 if first.code is None else int(value in first_read)
        ends[end] += 1
        aim = ends.index(min(ends))
        side = (end < aim) - (end > aim)  # +1: the timeout was too short for the aim
        # a band narrower than the step is jumped over: smaller steps after each jump
        scale = min(1.0, scale * 2) if side == 0 else scale / 2 if side == -last else scale
        last = side or last
        step = random.Random(n).uniform(0.2, 2.0) * scale
        timeout_ms = max(0.0, timeout_ms + side * step)
        # A asks again, while B has a transaction open
        again = attempt("commit again", a.commit_transaction, CALL_S)
        must_write(b, topics.config, b"b", f"b{n}".encode())
        b.commit_transaction(CALL_S)
        second_read, rules = topics.committed()
        assert second_read == [*first_read, f"b{n}"]
        assert (value in first_read) == (value in rules)
        if None in (first.code, again.code):  # "ok" is never said of a change that is not there
            assert value in first_read
        seen.append((first.error, again.error, value in first_read))
    print({outcome: seen.count(outcome) for outcome in sorted(set(seen))})
    assert _given_up(seen) == {True, False}, "the commits given up all had the same result"
    assert {again for first, again, _ in seen if first == "ok"} == {"_STATE"}


@pytest.fixture(scope="module")
def forgetful() -> Iterator[str]:
    """A broker that forgets an unused id after 10 s instead of 7 days."""
    if given := os.environ.get("PATTERNSTUDIO_KAFKA_FORGETFUL"):
        yield given
        return
    if shutil.which("docker") is None:
        pytest.skip("needs docker, or PATTERNSTUDIO_KAFKA_FORGETFUL")
    name, port = f"ps-sw-{uuid.uuid4().hex[:8]}", "27192"
    settings = {
        "NODE_ID": "1",
        "PROCESS_ROLES": "broker,controller",
        "LISTENERS": f"PLAINTEXT://:9092,CONTROLLER://:9093,EXTERNAL://:{port}",
        "ADVERTISED_LISTENERS": f"PLAINTEXT://localhost:9092,EXTERNAL://127.0.0.1:{port}",
        "LISTENER_SECURITY_PROTOCOL_MAP": "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,EXTERNAL:PLAINTEXT",
        "CONTROLLER_LISTENER_NAMES": "CONTROLLER",
        "INTER_BROKER_LISTENER_NAME": "PLAINTEXT",
        "CONTROLLER_QUORUM_VOTERS": "1@localhost:9093",
        "OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
        "TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
        "TRANSACTION_STATE_LOG_MIN_ISR": "1",
        "TRANSACTIONAL_ID_EXPIRATION_MS": "10000",
        "TRANSACTION_REMOVE_EXPIRED_TRANSACTION_CLEANUP_INTERVAL_MS": "2000",
        # the partitions forget a producer after a day, so after 7 days this has happened as well
        "PRODUCER_ID_EXPIRATION_MS": "10000",
        "PRODUCER_ID_EXPIRATION_CHECK_INTERVAL_MS": "2000",
    }
    env = [word for key, value in settings.items() for word in ("-e", f"KAFKA_{key}={value}")]
    publish = ["-p", f"127.0.0.1:{port}:{port}"]
    command = ["docker", "run", "-d", "--rm", "--name", name, "--memory", "1g", *publish, *env]
    subprocess.run([*command, IMAGE], check=True, timeout=300, stdout=subprocess.DEVNULL)
    try:
        bootstrap = f"127.0.0.1:{port}"
        admin = admin_mod.AdminClient({"bootstrap.servers": bootstrap, "log_level": 0})
        deadline = time.monotonic() + 60
        while True:
            try:
                admin.list_topics(timeout=5)
                break
            except ck.KafkaException:
                if time.monotonic() > deadline:
                    raise
        yield bootstrap
    finally:
        subprocess.run(
            ["docker", "rm", "-f", "-v", name], check=False, timeout=60, stdout=subprocess.DEVNULL
        )


@pytest.mark.parametrize("next_writer", ["before", "between", "none"])
def test_forgotten_id(forgetful: str, next_writer: str) -> None:
    """``next_writer``: before A writes again, between A's failed commit and its abort, or none."""
    topics = _Topics(forgetful, 1)
    try:
        a = topics.open_writer()
        topics.change(a, "old")
        sw.wait_until_forgotten(forgetful, topics.txn_id)
        if next_writer == "before":  # the id is known again, with another producer behind it
            topics.change(topics.open_writer(), "b")
        begin = attempt("begin", a.begin_transaction)
        calls = [begin, *_resume_and_commit(topics, a, 0)]
        if next_writer == "between":
            topics.change(topics.open_writer(), "b")
        back = _come_back(topics, a)
        _show(f"forgotten/{next_writer}", [*calls, *back])
        purged, refused = (E._PURGE_QUEUE, False, False), (E._STATE, False, False)
        assert _flags(calls) == [OK, purged, refused, refused, UNKNOWN_ID]
        if next_writer == "none":
            # the abort asked for a new producer id, so A is the newest writer, like a new producer
            assert _flags(back) == [OK] * 4
            assert topics.committed() == (["old", "a"], ["old"])
        else:
            assert _flags(back) == [ENDED, ENDED, DEAD, ENDED]
            assert topics.committed() == (["old", "b"], ["old", "b"])
        topics.change(topics.open_writer(), "c")
        assert _come_back(topics, a)[-1].code in FENCED
        assert topics.values(topics.rules)[-1] == "c"
    finally:
        topics.delete()


def test_barrier_is_the_stable_end(topics: _Topics) -> None:
    b = topics.open_writer()
    topics.change(b, "before")
    b.begin_transaction()
    barrier = must_write(b, topics.config, BARRIER, b"")
    for _ in range(2):
        assert sw.read_all(BOOTSTRAP, topics.config, "read_committed", upto=barrier)[1] == barrier
        assert sw.watermark(BOOTSTRAP, topics.config, "read_committed") == barrier
        assert sw.end_of_partition(BOOTSTRAP, topics.config, "read_uncommitted") == barrier + 1
        assert sw.high_watermark(BOOTSTRAP, topics.config) == barrier + 1
        must_write(b, topics.rules, b"r", b"more")  # elsewhere: changes nothing here
    b.abort_transaction(CALL_S)


@pytest.mark.parametrize("last", ["commit", "abort"])
def test_end_behind_transaction_markers(topics: _Topics, last: str) -> None:
    b = topics.open_writer()
    topics.change(b, "first")
    b.begin_transaction()
    topics.write_change(b, "last")
    (b.commit_transaction if last == "commit" else b.abort_transaction)(CALL_S)
    for topic, records in ((topics.config, 2), (topics.rules, 1)):
        sw.wait_until_settled(BOOTSTRAP, topic)
        end = sw.high_watermark(BOOTSTRAP, topic)
        assert end == 2 * (records + 1)  # two transactions, each with a marker
        assert sw.end_of_partition(BOOTSTRAP, topic, "read_committed") == end
        assert sw.end_of_partition(BOOTSTRAP, topic, "read_uncommitted") == end
        # what KafkaProbe asks
        part = ck.TopicPartition(topic, 0)
        asked = topics.admin.list_offsets({part: admin_mod.OffsetSpec.latest()})
        assert asked[part].result(CALL_S).offset == end


def test_default_isolation(topics: _Topics) -> None:
    """A reader without ``isolation.level``, as in the workers of 2.0.0."""
    b = topics.open_writer()
    topics.change(b, "committed")
    b.begin_transaction()
    topics.write_change(b, "aborted")
    b.abort_transaction(CALL_S)
    b.begin_transaction()
    barrier = must_write(b, topics.config, BARRIER, b"")
    must_write(b, topics.config, b"r", b"open")
    records, end = sw.read_all(BOOTSTRAP, topics.config, None, upto=barrier)
    values_seen = [value.decode() for key, value in records if key != BARRIER]
    assert values_seen == ["committed"]
    assert end == barrier
    everything, _ = sw.read_all(BOOTSTRAP, topics.config, "read_uncommitted")
    assert [v.decode() for k, v in everything if k != BARRIER] == ["committed", "aborted", "open"]
    b.abort_transaction(CALL_S)

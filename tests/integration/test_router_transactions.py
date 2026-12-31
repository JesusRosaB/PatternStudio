"""Exact copy between topics with Kafka transactions, the spike V4 of the router (design 14, R28).

``copy_loop.CopyLoop`` copies two source topics into a target, re-keyed by a field, in one
transaction per batch with the consumer's offsets (``send_offsets_to_transaction``). A
``read_committed`` reader of the target must get every record of the sources exactly once, counted by
the ``patternstudio-event-id: route:<topic>:<partition>:<offset>`` of each copy. A failing test means
that a fact has changed, and Tasks 26 and 30 must be looked at again.

Run on the development PC (Windows 11, Docker Desktop), the three brokers of
``docker-compose.three.yml`` (``apache/kafka:3.8.0``), Python 3.12, confluent-kafka 2.15.1
(librdkafka 2.15.1), on 2026-12-31; the whole module takes about 10 minutes::

    COMPOSE_PROJECT_NAME=ps3-t3-three docker compose -f tests/integration/docker-compose.three.yml up -d
    COMPOSE_PROJECT_NAME=ps3-t3-three python tests/integration/cluster.py
    COMPOSE_PROJECT_NAME=ps3-t3-three PATTERNSTUDIO_CLUSTER=1 \\
      PATTERNSTUDIO_KAFKA=127.0.0.1:27092,127.0.0.1:27093,127.0.0.1:27094 \\
      python -m pytest -m integration tests/integration/test_router_transactions.py

Each topic has three partitions and three replicas (``min.insync.replicas`` 2). Names of topics and
groups begin with ``PATTERNSTUDIO_ROUTER_PREFIX`` (default ``ps3-t3``). ``PATTERNSTUDIO_COPY_DEBUG=eos``
gives the copier's producer librdkafka's ``debug=eos`` log on stderr; no run needed it.

Findings
--------

**V4 holds for exactness: go, with two changes for Task 30.** Every run that finished was exact:
0 missing and 0 doubled of 100 000 events.

* Broker restarts (``test_copy_is_exact_under_broker_restarts``): each broker is killed (``docker
  kill``), stays down 5 s and is started, in turn, 5 rounds, while 100 000 events are written at about
  300 per second and copied. Exact in the 4 runs whose result was kept; a fifth run ended but its log
  was overwritten by the next one, a sixth froze (below). What the copier met, per run: 0 to 3
  ``send_offsets_to_transaction`` with ``NOT_COORDINATOR`` or ``_TIMED_OUT`` (neither abortable: the
  loop made a new producer, whose ``init_transactions`` settled the old transaction), and 0 or 1 with
  ``UNKNOWN_MEMBER_ID`` (abortable: the consumer had lost its group to a session timeout, 6 s, while
  the coordinator was down; aborted, and read again from the committed offsets). No commit failed.
* Copier killed (``test_copy_is_exact_when_the_copier_is_killed``): 100 000 events written first; a
  copier that keeps each transaction open 0.3 s is killed 20 times inside an open transaction
  (``TerminateProcess`` on Windows, the equivalent of ``kill -9``), after 1 to 4 commits each; the next
  one starts with the same ``transactional.id``. Exact in both runs; in the second the target held
  108 000 records, so 8 000 of the killed copiers' records were in aborted transactions, and the
  reader skipped them all.
* Latency (``test_latency_at_200_events_per_second``): 12 000 events at 200 per second, from the
  delivery report of the source record (the host's clock) to the moment a ``read_committed`` reader
  gets the copy: p50 63 ms and p99 141 to 203 ms, max 328 to 1219 ms, in two runs (a first run that
  began to write before the copier had its partitions had p99 813 ms); from the brokers'
  append time (``LogAppendTime``, the clock of the Docker VM) p50 71 ms and p99 144 to 192 ms. About
  9 transactions per second, 23 events each. The node1 target is Task 43.

What Task 30 takes from it:

1. The order of calls of ``CopyLoop``: ``begin_transaction``, produce the batch,
   ``send_offsets_to_transaction(position(assignment), consumer_group_metadata())``,
   ``commit_transaction`` (retried while ``retriable``). On ``txn_requires_abort``: abort, and seek to the
   group's committed offsets. On any other error, a failed abort included: a new producer with the
   same ``transactional.id``, then seek to the committed offsets. Seeking to the committed offsets is
   what makes an ambiguous outcome harmless: the records and the offsets of a transaction are
   committed together or not at all, and the new producer's ``init_transactions`` settles which.
2. **Copying stops while a coordinator is away.** The longest time without a commit was 41 to 47 s in
   the three runs that measured it: a session timeout and a rejoin of the group, a
   ``send_offsets_to_transaction`` that waits 30 s (``CALL_S``) before it fails. Routed rules see that as latency during a broker restart; the lag
   metric of Task 30 shows it, and Task 31 should not count it as a fault of the router.
3. **One run froze** (the second run of the restart test, in round 2): the test process used no CPU
   for 10 minutes, and a child ``docker container inspect`` that ``subprocess.run`` limits to 60 s was
   still running after 10 minutes. So no Python thread ran: some thread held the interpreter (the GIL)
   in a call that never returned. A native backtrace (gdb, no symbols) told nothing; the copier, the
   writer and the main thread were the only Python threads. Five later runs, with pytest's
   ``faulthandler_timeout`` set to dump the Python stacks, did not freeze again, so the call is not
   known. As for the workers (``test_broker_restart.py``: confluent-kafka 2.15.1 at times never returns
   from a call after a restart), the router needs a watchdog that does not need the GIL: the
   container's health check, or a liveness deadline that ends the process, so that the next router
   takes over; an exact copy survives that kill, as the second test shows.

The fallback (design V4: copy at least once with the event id ``route:<topic>:<partition>:<offset>``,
workers drop copies by event id, Task 26) is not needed for exactness. The copies carry that event id
anyway, so Task 26's dedup would also absorb copies if a later version of the client loses exactness.
"""

from __future__ import annotations

import json
import os
import queue
import random
import statistics
import subprocess
import sys
import threading
import time
import uuid
from collections import Counter
from collections.abc import Iterator
from itertools import pairwise
from pathlib import Path
from typing import Any

import pytest

pytestmark = pytest.mark.integration

ck: Any = pytest.importorskip("confluent_kafka")
admin_mod: Any = pytest.importorskip("confluent_kafka.admin")

from cluster import BROKERS, REPLICAS, make_topics
from copy_loop import EVENT_ID, CopyLoop, copy_key, event_id

BOOTSTRAP = os.environ.get("PATTERNSTUDIO_KAFKA", "")
PREFIX = os.environ.get("PATTERNSTUDIO_ROUTER_PREFIX", "ps3-t3")
HERE = Path(__file__).resolve().parent
EVENTS = 100_000  # of the two sources together
PARTITIONS = 3  # of each topic
KEYS = 997  # values of the key field
ROUNDS = 5  # of the broker restarts, each broker once per round
DOWN_S = 5.0  # that a broker stays down
KILLS = 20
HOLD_S = 0.3  # that the killed copier keeps each transaction open
RATE = 200  # events per second of the latency test
LATENCY_S = 60.0
WAIT_S = 600.0


def _needs_kafka() -> None:
    if not BOOTSTRAP:
        pytest.skip("PATTERNSTUDIO_KAFKA is not set")


class _Run:
    """The topics and the group of one test: two sources and a target."""

    def __init__(self, sources_config: dict[str, str] | None = None) -> None:
        run = uuid.uuid4().hex[:8]
        self.sources = [f"{PREFIX}-{run}-payments", f"{PREFIX}-{run}-logins"]
        self.target = f"{PREFIX}-{run}-routed"
        self.group = f"{PREFIX}-{run}-router"
        self.txn_id = f"{PREFIX}-{run}-router-1"
        self.admin = admin_mod.AdminClient({"bootstrap.servers": BOOTSTRAP})
        new = [
            admin_mod.NewTopic(s, PARTITIONS, REPLICAS, config=sources_config or {})
            for s in self.sources
        ]
        make_topics(self.admin, [*new, admin_mod.NewTopic(self.target, PARTITIONS, REPLICAS)])

    def loop(self, **more: Any) -> CopyLoop:
        return CopyLoop(
            BOOTSTRAP, self.group, self.sources, self.target, ["k"], self.txn_id, **more
        )

    def delete(self) -> None:
        for name, future in self.admin.delete_topics([*self.sources, self.target]).items():
            try:
                future.result(timeout=30)
            except Exception as exc:  # noqa: BLE001 - best-effort cleanup
                print(f"cleanup of {name} failed: {exc}")


@pytest.fixture
def run(cluster: Any) -> Iterator[_Run]:
    _needs_kafka()
    topics = _Run()
    try:
        yield topics
    finally:
        topics.delete()


class _Writer:
    """Writes the events of the sources, ``{"k": ..., "n": ...}``, round robin; ``rate`` per second,
    or as fast as it can. ``acked`` holds the monotonic time of each delivery report and the append
    time of the broker, by the event id of the record."""

    def __init__(self, sources: list[str], count: int, rate: float | None = None) -> None:
        self.sources, self.count, self.rate = sources, count, rate
        self.producer = ck.Producer(
            {
                "bootstrap.servers": BOOTSTRAP,
                "acks": "all",
                "enable.idempotence": True,
                "linger.ms": 0 if rate else 20,
                "message.timeout.ms": 300_000,
            }
        )
        self.errors: list[str] = []
        self.flushed = False
        self.acked: dict[bytes, tuple[float, int]] = {}
        self.thread = threading.Thread(target=self._write, daemon=True)

    def _stored(self, err: Any, msg: Any) -> None:
        if err is not None:
            self.errors.append(str(err))
        else:
            ident = event_id(msg.topic(), msg.partition(), msg.offset())
            self.acked[ident] = (time.monotonic(), msg.timestamp()[1])

    def _write(self) -> None:
        chance = random.Random(4)
        start = time.monotonic()
        for n in range(self.count):
            if self.rate:
                while (late := start + n / self.rate - time.monotonic()) > 0:
                    self.producer.poll(min(late, 0.002))
            value = json.dumps({"k": f"u{chance.randrange(KEYS)}", "n": n})
            while True:
                try:
                    self.producer.produce(
                        self.sources[n % 2], value=value, on_delivery=self._stored
                    )
                    break
                except BufferError:
                    self.producer.poll(0.1)
            self.producer.poll(0)
        self.flushed = self.producer.flush(WAIT_S) == 0

    def start(self) -> _Writer:
        self.thread.start()
        return self

    def done(self) -> None:
        self.thread.join(WAIT_S)
        assert not self.thread.is_alive(), "the writer did not finish"
        assert self.flushed and self.errors == []


def _reader(isolation: str) -> Any:
    return ck.Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"{PREFIX}-reader-{uuid.uuid4().hex}",  # never joined
            "enable.auto.commit": False,
            "enable.partition.eof": True,
            "isolation.level": isolation,
            "fetch.wait.max.ms": 50,
        }
    )


def _ends(topic: str) -> dict[int, int]:
    """The high watermark of each partition."""
    consumer = _reader("read_uncommitted")
    try:
        return {
            p: consumer.get_watermark_offsets(ck.TopicPartition(topic, p), 30, cached=False)[1]
            for p in range(PARTITIONS)
        }
    finally:
        consumer.close()


def _read_to_end(topic: str, isolation: str) -> list[Any]:
    """Every record that a reader with ``isolation`` gets, from the start to the high watermark:
    the end-of-partition event of ``read_committed`` comes behind the last marker (see
    ``test_shared_writer.py``), once no transaction is open."""
    ends = _ends(topic)
    consumer = _reader(isolation)
    records: list[Any] = []
    at_end: set[int] = set()
    try:
        consumer.assign([ck.TopicPartition(topic, p, ck.OFFSET_BEGINNING) for p in ends])
        deadline = time.monotonic() + WAIT_S
        while len(at_end) < len(ends):
            assert time.monotonic() < deadline, f"{topic}: ends {ends}, at the end {at_end}"
            msg = consumer.poll(0.5)
            if msg is None:
                continue
            if msg.error() is None:
                records.append(msg)
            elif msg.error().code() != ck.KafkaError._PARTITION_EOF:
                raise ck.KafkaException(msg.error())
            elif msg.offset() >= ends[msg.partition()]:
                at_end.add(msg.partition())
        return records
    finally:
        consumer.close()


def _lag(run: _Run) -> int:
    """Records of the sources behind the committed offsets of the copier's group."""
    ends = {(s, p): e for s in run.sources for p, e in _ends(s).items()}
    consumer = ck.Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": run.group})  # not joined
    try:
        parts = [ck.TopicPartition(s, p) for s, p in ends]
        committed = consumer.committed(parts, 30)
        return sum(ends[c.topic, c.partition] - max(c.offset, 0) for c in committed)
    finally:
        consumer.close()


def _wait_caught_up(run: _Run, alive: Any = None) -> None:
    deadline = time.monotonic() + WAIT_S
    while (behind := _lag(run)) > 0:
        assert time.monotonic() < deadline, f"the copier is {behind} records behind"
        if alive is not None:
            alive()
        time.sleep(1)


def _check(run: _Run) -> tuple[list[bytes], list[bytes]]:
    """What a ``read_committed`` reader of the target misses, and what it gets twice, by the event
    id of each record of the sources; the key and value of each copy are checked as well."""
    sources = {
        event_id(m.topic(), m.partition(), m.offset()): m.value()
        for s in run.sources
        for m in _read_to_end(s, "read_uncommitted")
    }
    copies: Counter[bytes] = Counter()
    for m in _read_to_end(run.target, "read_committed"):
        [ident] = [v for k, v in m.headers() or [] if k == EVENT_ID]
        copies[ident] += 1
        assert m.value() == sources[ident]
        assert m.key() == copy_key(m.value(), ["k"])
    missing = sorted(set(sources) - set(copies))
    doubled = sorted(i for i, n in copies.items() if n > 1)
    print(f"{len(sources)} events, {sum(copies.values())} copies")
    return missing, doubled


class _Thread:
    """A ``CopyLoop`` in a thread of the test; ``failed`` holds what ended it early."""

    def __init__(self, loop: CopyLoop) -> None:
        self.loop = loop
        self.failed: list[BaseException] = []
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    def _run(self) -> None:
        try:
            self.loop.run()
        except BaseException as exc:
            self.failed.append(exc)
            raise

    def alive(self) -> None:
        assert self.thread.is_alive(), f"the copier ended: {self.failed}"

    def stop(self) -> None:
        self.loop.stop()
        self.thread.join(120)
        assert not self.thread.is_alive(), "the copier did not stop"
        assert self.failed == []


def test_copy_is_exact_under_broker_restarts(cluster: Any, run: _Run) -> None:
    """Each broker is killed and started in turn, 5 rounds, while events are written and copied."""
    rate = EVENTS / (ROUNDS * len(BROKERS) * 22)  # spread over the restarts
    writer = _Writer(run.sources, EVENTS, rate).start()
    copier = _Thread(run.loop())
    begun = time.monotonic()
    try:
        for round_ in range(ROUNDS):
            for broker in BROKERS:
                started = time.monotonic()
                cluster.kill(broker)
                time.sleep(DOWN_S)
                copier.alive()
                cluster.start(broker)
                cluster.wait_in_sync(180)
                copier.alive()
                print(
                    f"round {round_ + 1}, broker {broker}: {time.monotonic() - started:.0f} s,"
                    f" {copier.loop.copied} copied, {len(writer.acked)} written"
                )
        writer.done()
        _wait_caught_up(run, copier.alive)
    finally:
        copier.stop()
    times = [begun, *copier.loop.committed_at]
    gap = max(b - a for a, b in pairwise(times))
    print(f"longest time without a commit: {gap:.0f} s; trouble: {copier.loop.trouble}")
    missing, doubled = _check(run)
    assert missing == [] and doubled == []


class _Copier:
    """``copy_loop.py`` as a program; a thread reads what it says, so that its output never fills."""

    def __init__(self, run: _Run, logs: Path, n: int, hold_s: float) -> None:
        cmd = [
            sys.executable, str(HERE / "copy_loop.py"),
            "--bootstrap", BOOTSTRAP, "--group", run.group,
            "--sources", ",".join(run.sources), "--target", run.target,
            "--key-fields", "k", "--txn-id", run.txn_id, "--hold-s", str(hold_s),
        ]  # fmt: skip
        path = [str(HERE), *filter(None, [os.environ.get("PYTHONPATH")])]
        env = {**os.environ, "PYTHONPATH": os.pathsep.join(path)}
        flags = subprocess.CREATE_NEW_PROCESS_GROUP if sys.platform == "win32" else 0
        with (logs / f"copier-{n}.log").open("wb") as err:
            self.proc = subprocess.Popen(
                cmd,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=err,
                text=True,
                env=env,
                creationflags=flags,
            )
        self.lines: queue.Queue[str | None] = queue.Queue()
        self.reading = threading.Thread(target=self._read, daemon=True)
        self.reading.start()

    def _read(self) -> None:
        assert self.proc.stdout is not None
        for line in self.proc.stdout:
            self.lines.put(line)
        self.lines.put(None)

    def wait_line(self, word: str) -> str:
        """The next line that begins with ``word``."""
        while (line := self.lines.get(timeout=WAIT_S)) is not None:
            if line.startswith(word):
                return line
        raise AssertionError(f"the copier ended (code {self.proc.wait()}) before it said {word!r}")

    def stop(self) -> str:
        assert self.proc.stdin is not None
        self.proc.stdin.write("stop\n")
        self.proc.stdin.flush()
        said = self.wait_line("stopped")
        assert self.proc.wait(60) == 0
        return said

    def kill(self) -> None:
        if self.proc.poll() is None:
            self.proc.kill()
        self.proc.wait(30)
        self.reading.join(30)  # its output ends with the process
        for pipe in (self.proc.stdin, self.proc.stdout):
            if pipe is not None:
                pipe.close()


def test_copy_is_exact_when_the_copier_is_killed(cluster: Any, run: _Run, tmp_path: Path) -> None:
    """A copier keeps each transaction open for a while and is killed in it (TerminateProcess on
    Windows, SIGKILL elsewhere), 20 times; the next one goes on with the same ``transactional.id``."""
    _Writer(run.sources, EVENTS).start().done()
    chance = random.Random(20)
    for n in range(KILLS):
        copier = _Copier(run, tmp_path, n, HOLD_S)
        try:
            for _ in range(chance.randint(1, 4)):
                copier.wait_line("committed")
            copier.wait_line("open")
            time.sleep(chance.uniform(0, HOLD_S * 0.8))
        finally:
            copier.kill()
    last = _Copier(run, tmp_path, KILLS, 0.0)
    try:
        _wait_caught_up(run)
        said = last.stop()
    finally:
        last.kill()
    print(said)
    # the killed copiers did leave records of open transactions, which the reader skips
    written = len(_read_to_end(run.target, "read_uncommitted"))
    print(f"{written} records in the target, aborted ones included")
    assert written > EVENTS
    missing, doubled = _check(run)
    assert missing == [] and doubled == []


@pytest.fixture
def timed_run(cluster: Any) -> Iterator[_Run]:
    _needs_kafka()
    topics = _Run({"message.timestamp.type": "LogAppendTime"})
    try:
        yield topics
    finally:
        topics.delete()


def test_latency_at_200_events_per_second(timed_run: _Run) -> None:
    """From the delivery report of an event (the host's clock), and from its append time (the
    broker's clock), to the moment a ``read_committed`` reader of the target gets its copy."""
    run = timed_run
    count = int(RATE * LATENCY_S)
    copier = _Thread(run.loop())
    reader = _reader("read_committed")
    by_report: list[float] = []
    by_append: list[float] = []
    try:
        reader.assign(
            [ck.TopicPartition(run.target, p, ck.OFFSET_BEGINNING) for p in range(PARTITIONS)]
        )
        assert copier.loop.assigned.wait(120), "the copier got no partitions"
        writer = _Writer(run.sources, count, RATE).start()
        deadline = time.monotonic() + LATENCY_S + 120
        seen: set[bytes] = set()
        while len(seen) < count:
            assert time.monotonic() < deadline, f"{len(seen)} of {count} copies"
            msg = reader.poll(0.05)
            if msg is None or msg.error() is not None:
                continue
            now, wall_ms = time.monotonic(), time.time() * 1000
            [ident] = [v for k, v in msg.headers() or [] if k == EVENT_ID]
            seen.add(ident)
            while ident not in writer.acked:  # the delivery report can come after the copy
                time.sleep(0.001)
            acked, appended_ms = writer.acked[ident]
            by_report.append((now - acked) * 1000)
            by_append.append(wall_ms - appended_ms)
        writer.done()
    finally:
        reader.close()
        copier.stop()

    def cut(values: list[float], q: int) -> float:
        return statistics.quantiles(values, n=100)[q - 1]

    p50_ms, p99_ms = cut(by_report, 50), cut(by_report, 99)
    print(
        f"latency of {count} copies at {RATE}/s: from the report p50 {p50_ms:.1f} ms,"
        f" p99 {p99_ms:.1f} ms, max {max(by_report):.1f} ms; from the append time p50"
        f" {cut(by_append, 50):.1f} ms, p99 {cut(by_append, 99):.1f} ms;"
        f" {copier.loop.transactions} transactions, trouble {copier.loop.trouble}"
    )
    assert p99_ms is not None

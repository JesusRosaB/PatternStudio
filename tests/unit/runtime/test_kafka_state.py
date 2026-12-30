"""``KafkaSnapshotStore`` over a fake broker with transactions, and its wiring in the worker.

The fake models what the store relies on: a transaction's records and offsets appear together or
not at all, the broker refuses offsets of an old generation, and an open transaction hides what
comes after it from ``read_committed``. ``tests/integration/test_kafka_state.py`` checks the same
against a real broker."""

from __future__ import annotations

import json
import threading
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest

from patternstudio.runtime import (
    ManualClock,
    MemoryBroker,
    MemoryRuleFeed,
    MemorySink,
    SourceError,
    Worker,
    WorkerConfig,
)
from patternstudio.runtime.__main__ import (
    EXIT_FAILURE,
    EXIT_OK,
    EXIT_USAGE,
    build_parser,
    delete_state,
    run,
)
from patternstudio.runtime.kafka import KafkaSource
from patternstudio.runtime.kafka_calls import BoundedCalls, ClientHungError
from patternstudio.runtime.kafka_state import (
    COOLDOWN_S,
    KafkaSnapshotStore,
    SnapshotNotSavedError,
    SnapshotUnavailableError,
)
from tests.unit.runtime.fakes import (
    FakeCluster,
    FakeConsumer,
    FakeError,
    FakeKafkaException,
    FakeProducer,
    _ev,
    _rule_json,
)


@dataclass
class _Row:
    key: bytes
    value: bytes | None
    headers: list[tuple[str, bytes]]


@dataclass
class _TxnError(FakeError):
    abort: bool = False

    def txn_requires_abort(self) -> bool:
        return self.abort


STALE = _TxnError(22, "ILLEGAL_GENERATION", abort=True)
TIMEOUT = _TxnError(-185, "_TIMED_OUT")


@dataclass
class _State:
    """The state topic (``None``: a compacted offset or a marker) and the group's generation."""

    partitions: int = 3
    logs: dict[int, list[_Row | None]] = field(default_factory=dict)
    offsets: dict[tuple[str, int], int] = field(default_factory=dict)
    generation: int = 1
    hidden: int = 0  # records after the last stable offset
    missing: bool = False
    fail: dict[str, list[BaseException]] = field(default_factory=dict)
    log: list[str] = field(default_factory=list)
    reads: list[int] = field(default_factory=list)
    hang: dict[str, threading.Event] = field(default_factory=dict)
    refuse: FakeError | None = None  # why no record is stored

    def hit(self, name: str) -> None:
        self.log.append(name)
        if name in self.hang:
            self.hang[name].wait(30)
            raise RuntimeError("the test is over")
        if self.fail.get(name):
            raise self.fail[name].pop(0)

    def rows(self) -> list[_Row]:
        return [r for log in self.logs.values() for r in log if r is not None]

    def compact(self) -> None:
        for log in self.logs.values():
            last = {r.key: i for i, r in enumerate(log) if r is not None}
            log[:] = [r if r is not None and last[r.key] == i else None for i, r in enumerate(log)]


class _Producer:
    def __init__(self, conf: dict[str, Any], state: _State) -> None:
        self.conf, self.state = conf, state
        self.open: list[tuple[int, _Row, Any]] = []
        self.sent: dict[tuple[str, int], int] = {}

    def init_transactions(self, timeout: float) -> None:
        self.state.hit("init")

    def begin_transaction(self) -> None:
        self.state.hit("begin")
        self.open, self.sent = [], {}

    def produce(
        self,
        topic: str,
        *,
        key: bytes,
        value: bytes | None,
        partition: int,
        headers: Any = None,
        on_delivery: Any,
    ) -> None:
        self.state.hit("produce")
        self.open.append((partition, _Row(key, value, headers), on_delivery))

    def flush(self, timeout: float) -> int:
        self.state.hit("flush")
        ends = {p: len(log) for p, log in self.state.logs.items()}
        for partition, row, on_delivery in self.open:
            ends[partition] = ends.get(partition, 0) + 1
            on_delivery(self.state.refuse, _Msg(row, ends[partition] - 1))
        return 0

    def send_offsets_to_transaction(self, offsets: list[Any], member: Any, timeout: float) -> None:
        self.state.hit("offsets")
        if member != self.state.generation:
            raise FakeKafkaException(STALE)
        self.sent = {(p.topic, p.partition): p.offset for p in offsets}

    def commit_transaction(self, timeout: float) -> None:
        self.state.hit("commit")
        for partition, row, _ in self.open:
            self.state.logs.setdefault(partition, []).append(row)
        for partition in {p for p, _, _ in self.open}:
            self.state.logs[partition].append(None)  # the marker
        self.state.offsets.update(self.sent)

    def abort_transaction(self, timeout: float) -> None:
        self.state.hit("abort")

    def purge(self) -> None:
        self.state.log.append("purge")

    def poll(self, timeout: float) -> int:
        return 0


@dataclass
class _Msg:
    row: _Row | None
    at: int

    def error(self) -> FakeError | None:
        return FakeError(-191, "_PARTITION_EOF") if self.row is None else None

    def offset(self) -> int:
        return self.at

    def key(self) -> bytes | None:
        return self.row and self.row.key

    def value(self) -> bytes | None:
        return self.row and self.row.value

    def headers(self) -> Any:
        return self.row and self.row.headers


class _Reader:
    def __init__(self, conf: dict[str, Any], state: _State) -> None:
        self.committed = conf["isolation.level"] == "read_committed"
        self.state = state
        self.at: tuple[int, int] | None = None

    def list_topics(self, topic: str, timeout: float) -> Any:
        self.state.hit("metadata")

        @dataclass
        class _T:
            partitions: dict[int, None]
            error: Any = None

        @dataclass
        class _M:
            topics: dict[str, _T]

        if self.state.missing:
            return _M({topic: _T({}, FakeError(3, "UNKNOWN_TOPIC_OR_PART"))})
        return _M({topic: _T(dict.fromkeys(range(self.state.partitions)))})

    def get_watermark_offsets(self, tp: Any, timeout: float, cached: bool) -> tuple[int, int]:
        assert cached is False
        end = len(self.state.logs.get(tp.partition, []))
        return 0, max(0, end - (self.state.hidden if self.committed else 0))

    def assign(self, tps: list[Any]) -> None:
        assert self.committed
        self.state.reads.append(tps[0].offset)
        self.at = (tps[0].partition, tps[0].offset)

    def unassign(self) -> None:
        self.at = None

    def poll(self, timeout: float) -> _Msg | None:
        self.state.hit("poll")
        if self.at is None:
            return None
        partition, offset = self.at
        log = self.state.logs.get(partition, [])
        while offset < len(log) and log[offset] is None:
            offset += 1
        self.at = (partition, offset + 1)
        return _Msg(log[offset] if offset < len(log) else None, offset)

    def close(self) -> None:
        self.state.log.append("closed")


class _Owner:
    def __init__(self, generation: int | None = 1) -> None:
        self.generation = generation
        self.owned = {("t", 0), ("t", 1), ("t", 2), ("u", 0)}

    def assign(self) -> set[tuple[str, int]]:
        return set(self.owned)

    def group_metadata(self) -> int | None:
        return self.generation


class _Clock:
    now = 0.0

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


def _store(state: _State, owner: _Owner | None = None, **kw: Any) -> KafkaSnapshotStore:
    clock = kw.pop("clock", None) or _Clock()
    store = KafkaSnapshotStore(
        "b:1",
        "state",
        kw.pop("group", "g"),
        consumer_factory=lambda conf: _Reader(conf, state),
        producer_factory=lambda conf: _Producer(conf, state),
        monotonic=clock,
        sleep=clock.sleep,
        **kw,
    )
    store.attach(owner or _Owner())
    return store


def _doc(n: int, size: int = 0) -> dict[str, Any]:
    import random

    noise = random.Random(n).randbytes(size).hex()  # does not compress to nothing
    return {"next_offset": n, "engine": noise}


def test_a_new_process_loads_the_latest_snapshot_and_the_offset_moves_with_it() -> None:
    state = _State()
    first = _store(state)
    assert first.load("t", 0) is None and first.corrupt_count == 0
    first.save("t", 0, _doc(1))
    first.save("t", 1, _doc(7))
    first.save("t", 0, _doc(2))
    assert state.offsets == {("t", 0): 2, ("t", 1): 7}
    second = _store(state)
    assert second.load("t", 0) == _doc(2) and second.load("t", 1) == _doc(7)
    assert second.load("t", 2) is None and second.load("u", 0) is None
    assert second.corrupt_count == 0


def test_groups_and_topics_that_share_the_state_topic_do_not_mix() -> None:
    state = _State(partitions=1)
    _store(state).save("t", 0, _doc(1))
    _store(state, group="other").save("t", 0, _doc(2))
    _store(state).save("u", 0, _doc(3))
    assert _store(state).load("t", 0) == _doc(1)
    assert _store(state, group="other").load("t", 0) == _doc(2)
    assert _store(state).load("u", 0) == _doc(3)


@pytest.mark.parametrize("compacted", [False, True])
def test_a_large_snapshot_is_cut_and_a_smaller_one_removes_the_rest(compacted: bool) -> None:
    state = _State()
    # the large one takes 20 parts and the small one a single part with any zlib
    store = _store(state, chunk_bytes=1000)
    store.save("t", 0, _doc(1, 20_000))
    assert len(state.rows()) >= 20 and all(len(r.value or b"") <= 1000 for r in state.rows())
    if compacted:
        state.compact()
    fresh = _store(state, chunk_bytes=1000)  # it learns from the load how many parts there are
    assert fresh.load("t", 0) == _doc(1, 20_000)
    fresh.save("t", 0, _doc(2))
    if compacted:
        state.compact()
        assert sum(r.value is not None for r in state.rows()) == 1
    assert _store(state).load("t", 0) == _doc(2)


def test_an_old_snapshot_behind_many_others_is_found_without_reading_everything_first() -> None:
    state = _State(partitions=1)
    store = _store(state)
    store.save("t", 1, _doc(5))
    for n in range(500):
        store.save("t", 0, _doc(n))
    state.reads.clear()
    assert store.load("t", 0) == _doc(499)
    assert len(state.reads) == 1 and state.reads[0] >= 900
    assert store.load("t", 1) == _doc(5)
    assert state.reads[-1] == 0


@pytest.mark.parametrize("where", ["produce", "flush", "offsets", "commit"])
def test_a_save_that_fails_half_way_leaves_the_previous_snapshot(where: str) -> None:
    state = _State()
    store = _store(state, chunk_bytes=100)
    store.save("t", 0, _doc(1, 500))
    state.fail[where] = [FakeKafkaException(_TxnError(1, "BROKEN", abort=True))]
    with pytest.raises(SnapshotNotSavedError):
        store.save("t", 0, _doc(2, 500))
    assert state.log[-1] == "abort"
    assert _store(state).load("t", 0) == _doc(1, 500) and state.offsets == {("t", 0): 1}
    store.save("t", 0, _doc(3))
    assert _store(state).load("t", 0) == _doc(3)


def test_a_stale_owner_cannot_replace_the_snapshot_of_the_new_one() -> None:
    state = _State()
    stale = _store(state, _Owner(1))
    stale.save("t", 0, _doc(1))
    state.generation = 2  # the group gave the partition to somebody else
    _store(state, _Owner(2)).save("t", 0, _doc(9))
    with pytest.raises(SnapshotNotSavedError):
        stale.save("t", 0, _doc(2))
    assert _store(state).load("t", 0) == _doc(9) and state.offsets == {("t", 0): 9}


def test_without_ownership_nothing_is_sent() -> None:
    state = _State()
    owner = _Owner(None)
    store = _store(state, owner)
    with pytest.raises(SnapshotNotSavedError, match="not owned"):
        store.save("t", 0, _doc(1))
    owner.generation = 1
    owner.owned = set()
    with pytest.raises(SnapshotNotSavedError, match="not owned"):
        store.save("t", 0, _doc(1))
    assert "begin" not in state.log


def test_a_timeout_replaces_the_producer_and_does_not_cost_one_wait_per_partition() -> None:
    state, clock = _State(), _Clock()
    store = _store(state, clock=clock)
    store.save("t", 0, _doc(1))
    state.fail["commit"] = [FakeKafkaException(TIMEOUT)]
    with pytest.raises(SnapshotNotSavedError):
        store.save("t", 0, _doc(2))
    assert state.log[-1] == "purge" and "abort" not in state.log
    calls = len(state.log)
    with pytest.raises(SnapshotNotSavedError, match="a moment ago: ."):
        store.save("t", 1, _doc(2))
    assert len(state.log) == calls
    clock.now += COOLDOWN_S
    store.save("t", 1, _doc(3))
    assert state.log.count("init") == 2
    assert _store(state).load("t", 0) == _doc(1)


@pytest.mark.parametrize("call", ["init", "offsets", "commit", "abort"])
def test_a_call_that_never_returns_costs_one_save_and_not_the_worker(call: str) -> None:
    state, never = _State(), threading.Event()
    store = _store(state, timeout_s=0.05, grace_s=0.05)
    if call == "abort":  # it follows a refused save
        state.fail["offsets"] = [FakeKafkaException(STALE)]
    state.hang[call] = never
    try:
        with pytest.raises(SnapshotNotSavedError):
            store.save("t", 0, {"next_offset": 7})
        assert state.offsets == {}
        assert store.metrics()["hung_calls"] == 1
        state.hang.clear()
        store._down_until = 0.0
        store.save("t", 0, {"next_offset": 8})  # with a new client: the other one is still inside
        assert state.log.count("init") == 2 and "purge" not in state.log
        assert state.offsets == {("t", 0): 8}
    finally:
        never.set()


def test_a_retriable_error_is_tried_again() -> None:
    state = _State()
    again = _TxnError(-185, "_TIMED_OUT", _retriable=True)
    state.fail["commit"] = [FakeKafkaException(again), FakeKafkaException(again)]
    _store(state).save("t", 0, _doc(1))
    assert _store(state).load("t", 0) == _doc(1)


def test_an_open_transaction_delays_the_load_instead_of_giving_an_older_snapshot() -> None:
    state = _State(partitions=1)
    store = _store(state)
    store.save("t", 0, _doc(1))
    store.save("t", 0, _doc(2))
    state.hidden = 2
    with pytest.raises(SnapshotUnavailableError, match="unfinished"):
        _store(state).load("t", 0)
    state.hidden = 0
    assert _store(state).load("t", 0) == _doc(2)


@pytest.mark.parametrize(
    "damage",
    [
        lambda rows: rows.pop(1),
        lambda rows: setattr(rows[1], "headers", rows[1].headers and [("snapshot", b"x")]),
        lambda rows: setattr(rows[0], "value", b"junk"),
        lambda rows: setattr(rows[0], "headers", []),
        lambda rows: [setattr(r, "headers", [("snapshot", b"1"), ("parts", b"1")]) for r in rows],
    ],
)
def test_damaged_data_counts_as_corrupt_and_gives_nothing(
    damage: Callable[[list[Any]], Any],
) -> None:
    state = _State(partitions=1)
    _store(state, chunk_bytes=100).save("t", 0, _doc(1, 500))
    del state.logs[0][-1]  # the marker
    damage(state.logs[0])
    store = _store(state)
    assert store.load("t", 0) is None and store.corrupt_count == 1
    store.save("t", 0, _doc(2))  # and it can be written again
    assert _store(state).load("t", 0) == _doc(2)


def test_a_snapshot_that_unpacks_beyond_the_limit_counts_as_corrupt() -> None:
    """A small record that unpacks to gigabytes (a zlib bomb, from anybody who may write the topic) is
    refused while it is unpacked, before it fills the worker's memory."""
    state = _State(partitions=1)
    big = {"next_offset": 1, "engine": "a" * 200_000}  # packs to a few hundred bytes
    _store(state).save("t", 0, big)
    assert _store(state).load("t", 0) == big
    store = _store(state, max_snapshot_bytes=100_000)
    assert store.load("t", 0) is None and store.corrupt_count == 1


def test_a_snapshot_beyond_the_limit_is_not_saved() -> None:
    """Saving it would lose the state at the next load, so the checkpoint fails and commits nothing."""
    state = _State(partitions=1)
    store = _store(state, max_snapshot_bytes=100_000)
    with pytest.raises(SnapshotNotSavedError, match="100000"):
        store.save("t", 0, {"next_offset": 1, "engine": "a" * 200_000})
    assert not state.logs.get(0) and store.metrics()["save_failures"] == 1


def test_a_snapshot_beyond_the_limit_is_not_compressed(monkeypatch: pytest.MonkeyPatch) -> None:
    """It can never be saved: no CPU for compressing it at every trigger."""
    import zlib

    from patternstudio.runtime import kafka_state

    packed: list[int] = []
    real = zlib.compress
    monkeypatch.setattr(
        kafka_state.zlib, "compress", lambda data, *a: packed.append(len(data)) or real(data, *a)
    )
    store = _store(_State(partitions=1), max_snapshot_bytes=100_000)
    with pytest.raises(SnapshotNotSavedError):
        store.save("t", 0, {"next_offset": 1, "engine": "a" * 200_000})
    assert packed == []


def test_a_snapshot_of_exactly_the_limit_is_saved_and_loaded() -> None:
    from patternstudio.runtime.snapshot import FORMAT, _dumps

    data = {"next_offset": 1, "engine": "a" * 50_000}
    envelope = {"format": FORMAT, "group": "g", "topic": "t", "partition": 0, "data": data}
    size = len(_dumps(envelope).encode("utf-8"))  # what save measures
    state = _State(partitions=1)
    _store(state, max_snapshot_bytes=size).save("t", 0, data)
    store = _store(state, max_snapshot_bytes=size)
    assert store.load("t", 0) == data and store.corrupt_count == 0
    with pytest.raises(SnapshotNotSavedError):
        _store(state, max_snapshot_bytes=size - 1).save("t", 0, data)


def test_headers_that_cannot_be_read_count_as_corrupt(monkeypatch: pytest.MonkeyPatch) -> None:
    state = _State(partitions=1)
    _store(state).save("t", 0, _doc(1))

    def unreadable(self: _Msg) -> Any:
        raise SystemError("returned a result with an exception set")

    with monkeypatch.context() as patch:
        patch.setattr(_Msg, "headers", unreadable)
        store = _store(state)
        assert store.load("t", 0) is None and store.corrupt_count == 1
    store.save("t", 0, _doc(2))
    assert _store(state).load("t", 0) == _doc(2)


def test_keys_of_others_in_the_topic_are_ignored() -> None:
    state = _State(partitions=1)
    store = _store(state)
    store.save("t", 0, _doc(1))
    for key in (b"", b"\xff", b"1", b"[1]", b"null", json.dumps(["g", "t", 0, "0"]).encode()):
        state.logs[0].append(_Row(key, b"x", []))
    assert store.load("t", 0) == _doc(1) and store.corrupt_count == 0


def test_what_is_not_strict_json_is_refused_and_the_previous_snapshot_stays() -> None:
    state = _State()
    store = _store(state)
    store.save("t", 0, _doc(1))
    with pytest.raises(ValueError):
        store.save("t", 0, {"next_offset": 2, "x": float("nan")})
    assert store.load("t", 0) == _doc(1)


def test_delete_removes_every_part() -> None:
    state = _State()
    _store(state, chunk_bytes=100).save("t", 0, _doc(1, 500))
    store = _store(state)
    store.delete("t", 0)
    store.delete("t", 1)
    assert store.load("t", 0) is None and store.corrupt_count == 0
    state.compact()
    assert all(r.value is None for r in state.rows())


def test_a_broker_that_does_not_answer_raises_instead_of_forgetting_the_state() -> None:
    state = _State()
    store = _store(state)
    state.fail["metadata"] = [FakeKafkaException(TIMEOUT)]
    with pytest.raises(SnapshotUnavailableError):
        store.load("t", 0)
    state.fail["poll"] = [FakeKafkaException(TIMEOUT)]
    store.save("t", 0, _doc(1))
    with pytest.raises(SnapshotUnavailableError):
        store.load("t", 0)
    assert store.load("t", 0) == _doc(1)


class _Lost(_Reader):
    """A client that, after a change of leader, says for ever that the partition does not exist."""

    lost = False

    def get_watermark_offsets(self, tp: Any, timeout: float, cached: bool) -> tuple[int, int]:
        if self.lost:
            raise FakeKafkaException(FakeError(-190, "_UNKNOWN_PARTITION"))
        return super().get_watermark_offsets(tp, timeout, cached)


def test_a_reader_that_no_longer_knows_the_topic_is_replaced() -> None:
    state = _State()
    made: list[_Lost] = []

    def reader(conf: dict[str, Any]) -> _Reader:
        made.append(_Lost(conf, state))
        return made[-1]

    store = KafkaSnapshotStore(
        *("b:1", "state", "g"),
        consumer_factory=reader,
        producer_factory=lambda conf: _Producer(conf, state),
    )
    store.attach(_Owner())
    store.save("t", 0, {"next_offset": 7})
    for old in made:
        old.lost = True
    with pytest.raises(SnapshotUnavailableError):
        store.load("t", 0)
    found = store.load("t", 0)
    assert found is not None and found["next_offset"] == 7
    assert len(made) == 4 and state.log.count("closed") == 2


def test_an_error_while_the_partitions_are_counted_is_waited_for() -> None:
    state, clock = _State(), _Clock()
    broken: list[bool] = [True]

    class _Flaky(_Reader):
        def get_watermark_offsets(self, tp: Any, timeout: float, cached: bool) -> tuple[int, int]:
            if broken[0]:
                raise FakeKafkaException(FakeError(-185, "_TIMED_OUT"))
            return super().get_watermark_offsets(tp, timeout, cached)

    store = KafkaSnapshotStore(
        *("b:1", "state", "g"),
        consumer_factory=lambda conf: _Flaky(conf, state),
        producer_factory=lambda conf: _Producer(conf, state),
        monotonic=clock,
        sleep=clock.sleep,
    )
    assert store.ready() is False
    broken[0] = False
    clock.now += 6
    assert store.ready() is True


def test_a_missing_topic_is_waited_for_and_then_fatal() -> None:
    state, clock = _State(missing=True), _Clock()
    store = _store(state, clock=clock)
    assert store.ready() is False and store.ready() is False
    assert state.log.count("metadata") == 1
    clock.now = 59
    assert store.ready() is False
    clock.now = 65
    with pytest.raises(SourceError, match="state"):
        store.ready()
    state.missing = False
    clock.now = 70
    assert store.ready() is True


# ------------------------------------------------------------------ settings that lose the state
KEPT = {"cleanup.policy": "compact", "retention.ms": "604800000", "retention.bytes": "-1"}


@pytest.mark.parametrize(
    ("change", "ok"),
    [
        ({}, True),
        ({"cleanup.policy": "delete"}, False),
        ({"cleanup.policy": "compact,delete"}, False),
        ({"cleanup.policy": "delete", "retention.ms": "-1"}, True),
        ({"cleanup.policy": "delete", "retention.ms": "-1", "retention.bytes": "1000"}, False),
    ],
)
def test_a_state_topic_that_forgets_is_refused(change: dict[str, str], ok: bool) -> None:
    store = _store(_State(), read_config=lambda topic: {**KEPT, **change})
    if ok:
        assert store.ready() is True
    else:
        with pytest.raises(SourceError, match="'state'.*cleanup.policy=compact"):
            store.ready()


def test_settings_that_cannot_be_read_are_only_warned_about(
    caplog: pytest.LogCaptureFixture,
) -> None:
    def denied(topic: str) -> dict[str, str]:
        raise FakeKafkaException(FakeError(29, "TOPIC_AUTHORIZATION_FAILED"))

    assert _store(_State(), read_config=denied).ready() is True
    assert "settings could not be read" in caplog.text and "compact" in caplog.text


@pytest.mark.parametrize("compacted", [False, True])
def test_partitions_added_to_the_state_topic_do_not_hide_the_snapshots(compacted: bool) -> None:
    state = _State(partitions=3)
    old = _store(state)
    for p in range(3):
        old.save("t", p, _doc(p + 1))
    if compacted:
        state.compact()
    state.partitions = 12
    new = _store(state)
    assert new.ready()
    assert [new.load("t", p) for p in range(3)] == [_doc(1), _doc(2), _doc(3)]
    new.save("t", 0, _doc(50))  # workers from before and after the change find each other's
    assert old.load("t", 0) == _doc(50) and set(state.logs) <= {0, 1, 2}


def test_workers_that_disagree_about_the_partitions_are_stopped() -> None:
    state = _State(partitions=1)
    early = _store(state)
    assert early.ready()  # it saves nothing yet
    state.partitions = 2
    late = _store(state)
    late.save("t", 0, _doc(1))
    late.save("t", 1, _doc(1))
    early.save("t", 0, _doc(2))
    with pytest.raises(SourceError, match="1 and 2 partitions"):
        _store(state).ready()


def test_transactions_that_do_not_work_are_noticed_before_the_first_event() -> None:
    state, clock = _State(), _Clock()
    broken = FakeKafkaException(_TxnError(15, "COORDINATOR_NOT_AVAILABLE"))
    state.fail["init"] = [broken] * 100
    store = _store(state, clock=clock)
    with pytest.raises(SourceError, match="transaction.state.log.replication.factor") as info:
        while not store.ready():
            clock.now += 5
            assert clock.now < 100
    assert "COORDINATOR_NOT_AVAILABLE" in str(info.value) and clock.now >= 60
    state.fail["init"] = [broken]
    store = _store(state, clock=clock)
    assert store.ready() is False
    clock.now += 5
    assert store.ready() is True
    store.save("t", 0, _doc(1))
    assert _store(state).load("t", 0) == _doc(1)


def _until_it_gives_up(store: KafkaSnapshotStore, clock: _Clock) -> str:
    with pytest.raises(SourceError) as info:
        while not store.ready():
            clock.now += 5
            assert clock.now < 200
    return str(info.value)


def test_a_missing_permission_is_named_before_the_first_event() -> None:
    state, clock = _State(), _Clock()
    state.refuse = FakeError(29, "TOPIC_AUTHORIZATION_FAILED")
    assert "needs Write on topic 'state'" in _until_it_gives_up(_store(state, clock=clock), clock)

    # the client may only say that it threw the record away, and why when asked to commit
    state, clock = _State(), _Clock()
    state.refuse = FakeError(-152, "_PURGE_QUEUE")
    why = FakeKafkaException(_TxnError(29, "TOPIC_AUTHORIZATION_FAILED", abort=True))
    state.fail["commit"] = [why] * 100
    assert "needs Write on topic 'state'" in _until_it_gives_up(_store(state, clock=clock), clock)

    class _Blind(_Reader):
        def poll(self, timeout: float) -> Any:
            message = super().poll(timeout)
            if message is not None:
                message.error = lambda: FakeError(29, "TOPIC_AUTHORIZATION_FAILED")  # type: ignore[method-assign]
            return message

    state, clock = _State(), _Clock()
    store = KafkaSnapshotStore(
        *("b:1", "state", "g"),
        consumer_factory=lambda conf: _Blind(conf, state),
        producer_factory=lambda conf: _Producer(conf, state),
        monotonic=clock,
        sleep=clock.sleep,
    )
    assert "needs Read on topic 'state'" in _until_it_gives_up(store, clock)


def test_a_reader_without_rights_on_its_group_reads_anyway() -> None:
    """It never joins the group, so the refusal of the coordinator does not matter."""

    class _NoGroup(_Reader):
        refused = 0

        def poll(self, timeout: float) -> Any:
            if not self.refused:
                self.refused = 1
                message = _Msg((b"", b"", []), 0)
                message.error = lambda: FakeError(30, "GROUP_AUTHORIZATION_FAILED")  # type: ignore[method-assign]
                return message
            return super().poll(timeout)

    state = _State()
    store = KafkaSnapshotStore(
        *("b:1", "state", "g"),
        consumer_factory=lambda conf: _NoGroup(conf, state),
        producer_factory=lambda conf: _Producer(conf, state),
    )
    store.attach(_Owner())
    assert store.ready()
    store.save("t", 0, _doc(1))
    assert store.load("t", 0) == _doc(1)


def test_a_broker_that_never_ends_a_transaction_is_noticed_before_the_first_event() -> None:
    state, clock = _State(), _Clock()
    store = _store(state, clock=clock)
    state.hidden = 2
    assert "the broker did not end it" in _until_it_gives_up(store, clock)


def test_an_open_transaction_is_waited_for_once_and_only_where_it_is() -> None:
    state, clock = _State(partitions=1), _Clock()
    store = _store(state, clock=clock, settle_s=1.0)
    for p in range(3):
        store.save("t", p, _doc(p))
    state.hidden = 1
    for _ in range(4):  # each partition, again and again: the worker waits one time only
        for p in range(3):
            with pytest.raises(SnapshotUnavailableError) as info:
                store.load("t", p)
            assert info.value.retry_ms == 1000
    assert clock.now < 1.1
    state.hidden = 0
    assert store.load("t", 1) == _doc(1)


# ------------------------------------------------------------------------- source and worker
def test_the_source_keeps_the_membership_of_the_assignment() -> None:
    cluster = FakeCluster()
    cluster.produce("t", 0, b"k", b"{}")
    consumer: Any = None

    def factory(conf: dict[str, Any]) -> FakeConsumer:
        nonlocal consumer
        consumer = FakeConsumer(conf, cluster)
        return consumer

    source = KafkaSource("b:1", "g", ["t"], consumer_factory=factory)
    seen: list[tuple[str, Any]] = []
    source.on_rebalance(
        lambda tps: seen.append(("revoked", source.group_metadata())),
        lambda tps: seen.append(("assigned", source.group_metadata())),
    )
    assert source.group_metadata() is None
    consumer.rebalance("assign", [("t", 0)])
    source.poll()
    consumer.generation += 1  # the client would already know: not what the worker processed under
    assert source.group_metadata() == 1
    consumer.rebalance("revoke", [("t", 0)])
    consumer.rebalance("assign", [("t", 0)])
    source.poll()
    source.poll()
    consumer.rebalance("lost", [("t", 0)])
    source.poll()
    assert seen == [("assigned", 1), ("revoked", 1), ("assigned", 2), ("revoked", None)]


def _cli(
    state: _State,
    cluster: FakeCluster,
    *extra: str,
    steps: int = 12,
    confs: list[dict[str, Any]] | None = None,
) -> int:
    def consumer(conf: dict[str, Any]) -> Any:
        if confs is not None:
            confs.append(conf)
        if "-state-reader-" in conf["group.id"]:
            return _Reader(conf, state)
        c = FakeConsumer(conf, cluster)
        if conf["group.id"] == "g":
            c.rebalance("assign", [("t", 0)])
        return c

    def producer(conf: dict[str, Any]) -> Any:
        if confs is not None:
            confs.append(conf)
        return _Producer(conf, state) if "transactional.id" in conf else FakeProducer(conf)

    left = iter(range(1000))
    args = build_parser().parse_args(
        ["worker", "--bootstrap", "b:1", "--events", "t=default", "--group", "g",
         "--rules-topic", "rules", *extra]
    )  # fmt: skip
    return run(
        args,
        lambda: next(left) >= steps,
        consumer_factory=consumer,
        producer_factory=producer,
        idle_sleep=lambda s: None,
    )


def test_cli_keeps_the_state_in_the_topic(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    state, cluster = _State(), FakeCluster()
    cluster.produce("rules", 0, b"a", _rule_json("a"))
    for i in range(5):
        cluster.produce("t", 0, b"k", _ev(t="A", n=i))
    assert _cli(state, cluster, "--state-topic", "state") == EXIT_OK
    assert state.offsets == {("t", 0): 5}
    saved = _store(state).load("t", 0)
    assert saved is not None and saved["next_offset"] == 5 and "a" in saved["rules_version"]
    assert list(tmp_path.iterdir()) == []
    assert state.log.count("closed") == 2


def test_cli_refuses_two_places_for_the_state_or_none(capsys: pytest.CaptureFixture[str]) -> None:
    base = ["worker", "--bootstrap", "b:1", "--events", "t=default"]
    for argv in (base, [*base, "--state-dir", "d", "--state-topic", "s"]):
        with pytest.raises(SystemExit) as exc:
            build_parser().parse_args(argv)
        assert exc.value.code == EXIT_USAGE
    capsys.readouterr()
    for name in ("t", "rules", "patternstudio.alerts", " "):
        assert _cli(_State(), FakeCluster(), "--state-topic", name) == EXIT_USAGE
        assert "--state-topic" in capsys.readouterr().err


def test_cli_exits_when_the_state_topic_does_not_exist(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(KafkaSnapshotStore, "ready", _raise)
    cluster = FakeCluster()
    cluster.produce("rules", 0, b"a", _rule_json("a"))
    assert _cli(_State(missing=True), cluster, "--state-topic", "state") == EXIT_FAILURE


def _raise(self: Any) -> bool:
    raise SourceError("state topic 'state': does not exist")


def test_the_offset_is_committed_once_and_a_stall_does_not_move_it_back(tmp_path: Path) -> None:
    """The transaction commits it; a second, plain commit makes the broker log a warning."""
    cluster = FakeCluster()
    for i in range(4):
        cluster.produce("t", 0, b"k", _ev(t="A", n=i))
    consumer = FakeConsumer({"group.id": "g"}, cluster)
    source = KafkaSource("b:1", "g", ["t"], consumer_factory=lambda conf: consumer)
    state = _State()
    store = _store(state, source)  # type: ignore[arg-type]
    worker = Worker(
        source,
        MemoryRuleFeed(MemoryBroker()),
        MemorySink(),
        store,
        ManualClock(),
        WorkerConfig(topics={"t": "default"}, snapshot_every_events=1),
    )
    # processor time moves in steps of 16 ms on Windows; a paced save would wait for the manual clock
    worker._cpu = lambda: 0.0
    consumer.rebalance("assign", [("t", 0)])
    for _ in range(4):
        worker.step()
    assert state.offsets == {("t", 0): 4} and consumer.commits == []
    assert source.confirm_ownership()
    assert consumer.commits == [[("t", 0, 4)]]


def test_connection_options_of_one_client_reach_the_state_store() -> None:
    state, cluster = _State(), FakeCluster()
    cluster.produce("rules", 0, b"a", _rule_json("a"))
    confs: list[dict[str, Any]] = []
    assert (
        _cli(
            state,
            cluster,
            *("--state-topic", "state"),
            *("--consumer-config", "security.protocol=SSL"),
            *("--consumer-config", "session.timeout.ms=6000"),
            *("--producer-config", "sasl.username=me", "--producer-config", "linger.ms=5"),
            confs=confs,
        )
        == EXIT_OK
    )
    readers = [c for c in confs if "-state-reader-" in c.get("group.id", "")]
    [producer] = [c for c in confs if "transactional.id" in c]
    assert len(readers) == 2
    for conf in (*readers, producer):
        assert conf["security.protocol"] == "SSL" and conf["sasl.username"] == "me"
        assert not {"session.timeout.ms", "linger.ms"} & set(conf)


def test_the_cli_removes_one_snapshot(capsys: pytest.CaptureFixture[str]) -> None:
    state = _State()
    store = _store(state)
    store.save("t", 0, _doc(1))
    store.save("t", 1, _doc(2))

    def forget(topic: str) -> int:
        args = build_parser().parse_args(
            ["delete-state", "--bootstrap", "b:1", "--state-topic", "state", "--group", "g",
             "--topic", topic, "--partition", "0"]
        )  # fmt: skip
        return delete_state(
            args,
            consumer_factory=lambda conf: _Reader(conf, state),
            producer_factory=lambda conf: _Producer(conf, state),
        )

    assert forget("t") == EXIT_OK
    assert "deleted" in capsys.readouterr().out
    assert _store(state).load("t", 0) is None and _store(state).load("t", 1) == _doc(2)
    assert forget("other") == EXIT_FAILURE
    assert "no snapshot" in capsys.readouterr().err


def test_bounded_calls_give_the_answer_the_error_or_up() -> None:
    calls, never = BoundedCalls(0.05), threading.Event()
    assert calls.run(lambda timeout: timeout * 2, 0.01) == 0.02
    with pytest.raises(KeyError):
        calls.run(lambda timeout: {}["x"], 0.01)
    assert calls.hung == 0
    try:
        with pytest.raises(ClientHungError, match="did not return"):
            calls.run(lambda timeout: never.wait(), 0.01)
    finally:
        never.set()
    assert calls.hung == 1

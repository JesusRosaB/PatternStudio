"""``KafkaSnapshotStore`` over a fake broker with transactions, and its wiring in the worker.

The fake models what the store relies on: a transaction's records and offsets appear together or
not at all, the broker refuses offsets of an old generation, and an open transaction hides what
comes after it from ``read_committed``. ``tests/integration/test_kafka_state.py`` checks the same
against a real broker."""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest

from patternstudio.runtime import SourceError
from patternstudio.runtime.__main__ import EXIT_FAILURE, EXIT_OK, EXIT_USAGE, build_parser, run
from patternstudio.runtime.kafka import KafkaSource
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

    def hit(self, name: str) -> None:
        self.log.append(name)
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
        headers: Any,
        on_delivery: Any,
    ) -> None:
        self.state.hit("produce")
        self.open.append((partition, _Row(key, value, headers), on_delivery))

    def flush(self, timeout: float) -> int:
        self.state.hit("flush")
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
        return 0, end - (self.state.hidden if self.committed else 0)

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
    store = _store(state, chunk_bytes=100)
    store.save("t", 0, _doc(1, 2000))
    assert len(state.rows()) > 10 and all(len(r.value or b"") <= 100 for r in state.rows())
    if compacted:
        state.compact()
    fresh = _store(state, chunk_bytes=100)  # it learns from the load how many parts there are
    assert fresh.load("t", 0) == _doc(1, 2000)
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
    with pytest.raises(SnapshotNotSavedError, match="a moment ago"):
        store.save("t", 1, _doc(2))
    assert len(state.log) == calls
    clock.now += COOLDOWN_S
    store.save("t", 1, _doc(3))
    assert state.log.count("init") == 2
    assert _store(state).load("t", 0) == _doc(1)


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


def _cli(state: _State, cluster: FakeCluster, *extra: str, steps: int = 12) -> int:
    def consumer(conf: dict[str, Any]) -> Any:
        if "isolation.level" in conf:
            return _Reader(conf, state)
        c = FakeConsumer(conf, cluster)
        if conf["group.id"] == "g":
            c.rebalance("assign", [("t", 0)])
        return c

    def producer(conf: dict[str, Any]) -> Any:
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

"""Helpers for ``test_shared_writer.py``: transactional writers, and what a reader can see of them.

Run as a program it is a writer that can be killed inside its commit.
"""

from __future__ import annotations

import sys
import time
from collections.abc import Callable
from typing import Any, NamedTuple

import confluent_kafka as ck

BARRIER = b'["barrier"]'
CALL_S = 30.0  # limit of one call of the client
WAIT_S = 60.0  # limit of one wait for a condition


class Call(NamedTuple):
    """What one call of a writer answered; ``code`` is None when it succeeded."""

    name: str
    code: int | None
    error: str = "ok"
    fatal: bool = False
    abortable: bool = False
    retriable: bool = False
    text: str = ""


def _call(name: str, error: Any) -> Call:
    if error is None:
        return Call(name, None)
    return Call(
        *(name, error.code(), error.name()),
        *(error.fatal(), error.txn_requires_abort(), error.retriable(), error.str()),
    )


def attempt(name: str, function: Callable[..., Any], *args: Any) -> Call:
    try:
        function(*args)
    except ck.KafkaException as exc:
        return _call(name, exc.args[0])
    return Call(name, None)


def new_producer(bootstrap: str, txn_id: str, timeout_ms: int = 10_000) -> Any:
    """A writer as the replicated API will have it, before ``init_transactions``."""
    return ck.Producer(
        {
            "bootstrap.servers": bootstrap,
            "transactional.id": txn_id,
            "transaction.timeout.ms": timeout_ms,
            "message.timeout.ms": timeout_ms,
            "socket.timeout.ms": timeout_ms,
            "enable.idempotence": True,
            "acks": "all",
            "partitioner": "consistent",
            "linger.ms": 0,
            "log_level": 0,  # the errors are what the tests look at
        }
    )


def open_writer(bootstrap: str, txn_id: str, timeout_ms: int = 10_000) -> Any:
    """A new producer with ``init_transactions`` done: older writers of the id are fenced, and what
    they left open is settled. ``timeout_ms`` is the transaction timeout."""
    producer = new_producer(bootstrap, txn_id, timeout_ms)
    producer.init_transactions(CALL_S)
    return producer


def write(producer: Any, topic: str, key: bytes, value: bytes) -> tuple[Call, int]:
    """Write one record and wait for its delivery report: the answer, and the offset (or -1)."""
    reports: list[tuple[Any, int]] = []
    try:
        producer.produce(
            topic, value, key, on_delivery=lambda e, m: reports.append((e, m.offset()))
        )
    except ck.KafkaException as exc:
        return _call("produce", exc.args[0]), -1
    try:
        producer.flush(CALL_S)
    except (ck.KafkaException, SystemError) as exc:
        # The client raises a fatal error from the flush() or poll() that hears of it, with or
        # without an error_cb. A delivery callback that runs in the same call finds that exception
        # already set: it fails with a SystemError, and its report is lost.
        cause = exc if isinstance(exc, ck.KafkaException) else exc.__cause__
        assert isinstance(cause, ck.KafkaException), exc
        return _call("flush", cause.args[0]), -1
    if not reports:
        raise AssertionError(f"no delivery report within {CALL_S} s")
    [(error, offset)] = reports
    return _call("delivery", error), offset if error is None else -1


def must_write(producer: Any, topic: str, key: bytes, value: bytes) -> int:
    call, offset = write(producer, topic, key, value)
    assert call.code is None, call
    return offset


def fill(producer: Any, topic: str) -> None:
    """Records that the commit has to send first, so that it takes some milliseconds."""
    for _ in range(500):
        producer.produce(topic, b"", BARRIER)


def _reader(bootstrap: str, isolation: str | None) -> Any:
    conf = {
        "bootstrap.servers": bootstrap,
        "group.id": "shared-writer-test",  # never joined, nothing is committed
        "enable.auto.commit": False,
        "enable.partition.eof": True,
        "auto.offset.reset": "error",
        "fetch.wait.max.ms": 50,  # the end is reported sooner
    }
    if isolation is not None:
        conf["isolation.level"] = isolation
    return ck.Consumer(conf)


def read_all(
    bootstrap: str, topic: str, isolation: str | None, *, upto: int = 0
) -> tuple[list[tuple[bytes, bytes]], int]:
    """The records from the start, and the position in the first end-of-partition event that is not
    before ``upto``. Without ``isolation`` the reader has the default of the client."""
    consumer = _reader(bootstrap, isolation)
    records: list[tuple[bytes, bytes]] = []
    try:
        consumer.assign([ck.TopicPartition(topic, 0, ck.OFFSET_BEGINNING)])
        deadline = time.monotonic() + WAIT_S
        while time.monotonic() < deadline:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error() is None:
                records.append((message.key(), message.value()))
            elif message.error().code() != ck.KafkaError._PARTITION_EOF:
                raise ck.KafkaException(message.error())
            elif message.offset() >= upto:
                return records, message.offset()
        raise AssertionError(f"{topic}: no end at or behind {upto} within {WAIT_S} s")
    finally:
        consumer.close()


def end_of_partition(bootstrap: str, topic: str, isolation: str) -> int:
    """The position that the end-of-partition event reports to a reader that started at 0."""
    return read_all(bootstrap, topic, isolation)[1]


def watermark(bootstrap: str, topic: str, isolation: str) -> int:
    """The end that the broker answers: with ``read_uncommitted`` the high watermark, with
    ``read_committed`` the stable end."""
    consumer = _reader(bootstrap, isolation)
    try:
        part = ck.TopicPartition(topic, 0)
        end: int = consumer.get_watermark_offsets(part, timeout=CALL_S, cached=False)[1]
        return end
    finally:
        consumer.close()


def high_watermark(bootstrap: str, topic: str) -> int:
    return watermark(bootstrap, topic, "read_uncommitted")


def wait_until_settled(bootstrap: str, topic: str) -> None:
    """Wait until no transaction is open in the topic. By the protocol a commit may
    answer before its marker is in the partitions; no test here has measured such a delay."""
    deadline = time.monotonic() + WAIT_S
    while time.monotonic() < deadline:
        if watermark(bootstrap, topic, "read_committed") == high_watermark(bootstrap, topic):
            return
        time.sleep(0.05)
    raise AssertionError(f"{topic}: a transaction is still open after {WAIT_S} s")


def committed_values(bootstrap: str, topic: str) -> list[str]:
    """What a ``read_committed`` reader gets once no transaction is open, without barriers."""
    wait_until_settled(bootstrap, topic)
    records, _ = read_all(bootstrap, topic, "read_committed", upto=high_watermark(bootstrap, topic))
    return [value.decode() for key, value in records if key != BARRIER]


def wait_until_forgotten(bootstrap: str, txn_id: str) -> None:
    """Wait until the broker deletes the id: a record without a value in its transaction log."""
    log = "__transaction_state"
    consumer = _reader(bootstrap, "read_uncommitted")
    try:
        parts = consumer.list_topics(log, timeout=CALL_S).topics[log].partitions
        consumer.assign([ck.TopicPartition(log, p, ck.OFFSET_BEGINNING) for p in parts])
        name = txn_id.encode()
        deadline = time.monotonic() + WAIT_S
        while time.monotonic() < deadline:
            message = consumer.poll(1.0)
            if message is None or message.error() is not None:
                continue
            # the key is a version and a length, two bytes each, and the id
            if message.key()[4:] == name and message.value() is None:
                return
        raise AssertionError(f"{txn_id} is still known after {WAIT_S} s")
    finally:
        consumer.close()


HOLD_S = 0.1  # between "ready" and the commit, so that the kill can also come before it


def _commit_and_be_killed(bootstrap: str, txn_id: str, config: str, rules: str, value: str) -> None:
    producer = open_writer(bootstrap, txn_id)
    producer.begin_transaction()
    must_write(producer, config, BARRIER, b"")
    must_write(producer, rules, b"r", value.encode())
    must_write(producer, config, b"r", value.encode())
    print("ready", flush=True)
    fill(producer, rules)
    time.sleep(HOLD_S)
    print("started", flush=True)
    producer.commit_transaction(CALL_S)
    print("returned", flush=True)
    time.sleep(WAIT_S)  # until it is killed


if __name__ == "__main__":
    _commit_and_be_killed(*sys.argv[1:])

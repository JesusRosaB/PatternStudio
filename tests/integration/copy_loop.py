"""A transactional copy between topics, as the router of 3.0 will make it (V4, R28).

Each batch that the consumer gives is copied in one transaction: the records, keyed by the JSON of
the values of the key fields, and the consumer's positions, sent with
``send_offsets_to_transaction``. A ``read_committed`` reader of the target sees every record of the
sources once, or not yet. Each copy carries
``patternstudio-event-id: route:<topic>:<partition>:<offset>``, the id that the router sets when an
event has none, so that a test can count the copies.

What the loop does when a call fails, in the order of the calls:

* ``commit_transaction``: retried while the error is ``retriable``.
* any call, with ``txn_requires_abort``: ``abort_transaction``, and the consumer goes back to the
  committed offsets of its group. The records of the batch come again.
* any call, with a fatal error, or a failed abort: a new producer with the same ``transactional.id``.
  Its ``init_transactions`` settles what the old one left (committed or aborted, the records and the
  offsets alike), and the consumer goes back to the committed offsets, which say which.

Task 30 makes the router with the same order of calls. Run as a program it is a copier that a test
can kill inside a transaction: it says ``open <n>`` when the records of transaction ``n`` are
produced and ``committed <n>`` after the commit, and stops on a line ``stop`` on its input.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import threading
import time
from collections.abc import Callable, Sequence
from typing import Any

import confluent_kafka as ck

EVENT_ID = "patternstudio-event-id"
BATCH = 500  # records in one transaction at most
CALL_S = 30.0  # limit of one call of the client


def event_id(topic: str, partition: int, offset: int) -> bytes:
    return f"route:{topic}:{partition}:{offset}".encode()


def copy_key(value: bytes, key_fields: Sequence[str]) -> bytes:
    event = json.loads(value)
    return json.dumps([event.get(f) for f in key_fields], separators=(",", ":")).encode()


class CopyLoop:
    """Copies the records of ``sources`` into ``target``, exactly once for a ``read_committed``
    reader. ``hold_s`` keeps every transaction open that long before its offsets are sent; ``say``
    hears ``open <n>`` and ``committed <n>``."""

    def __init__(
        self,
        bootstrap: str,
        group: str,
        sources: Sequence[str],
        target: str,
        key_fields: Sequence[str],
        txn_id: str,
        *,
        hold_s: float = 0.0,
        say: Callable[[str], None] | None = None,
    ) -> None:
        self.bootstrap, self.txn_id = bootstrap, txn_id
        self.sources, self.target, self.key_fields = list(sources), target, list(key_fields)
        self.hold_s, self.say = hold_s, say or (lambda line: None)
        self.consumer = ck.Consumer(
            {
                "bootstrap.servers": bootstrap,
                "group.id": group,
                "isolation.level": "read_committed",
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
                "session.timeout.ms": 6000,
                "heartbeat.interval.ms": 1000,
            }
        )
        self.producer: Any = None
        self.copied = 0  # records in committed transactions
        self.transactions = 0
        self.committed_at: list[float] = []  # the monotonic time of each commit
        self.trouble: list[str] = []  # each failed call, with what the loop did
        self.assigned = threading.Event()  # set once the group has given it partitions
        self._stop = threading.Event()

    def _new_producer(self) -> None:
        config = {
            "bootstrap.servers": self.bootstrap,
            "transactional.id": self.txn_id,
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 5,
            "log_level": 3,
        }
        if debug := os.environ.get("PATTERNSTUDIO_COPY_DEBUG"):
            config.update({"debug": debug, "log_level": 7})
        self.producer = ck.Producer(config)
        while True:
            try:
                self.producer.init_transactions(CALL_S)
                return
            except ck.KafkaException as exc:
                error = exc.args[0]
                self.trouble.append(f"init_transactions: {error.name()}")
                if not error.retriable():
                    raise

    def run(self) -> None:
        self._new_producer()
        self.consumer.subscribe(self.sources, on_assign=lambda c, parts: self.assigned.set())
        try:
            while not self._stop.is_set():
                batch = self.consumer.consume(BATCH, 0.1)
                records = [m for m in batch if m.error() is None]
                for m in batch:
                    if m.error() is not None:
                        self.trouble.append(f"consume: {m.error().name()}")
                if records:
                    self._copy(records)
        finally:
            self.consumer.close()
            if self.producer is not None:
                self.producer.flush(CALL_S)

    def stop(self) -> None:
        self._stop.set()

    def _copy(self, records: list[Any]) -> None:
        number = self.transactions + 1
        step = "begin_transaction"
        try:
            self.producer.begin_transaction()
            step = "produce"
            for m in records:
                self._produce(m)
            self.say(f"open {number}")
            if self.hold_s:
                time.sleep(self.hold_s)
            step = "send_offsets_to_transaction"
            positions = [p for p in self.consumer.position(self.consumer.assignment())]
            self.producer.send_offsets_to_transaction(
                [p for p in positions if p.offset >= 0],
                self.consumer.consumer_group_metadata(),
                CALL_S,
            )
            step = "commit_transaction"
            self._commit()
        except ck.KafkaException as exc:
            self._recover(step, exc.args[0])
            return
        self.transactions = number
        self.copied += len(records)
        self.committed_at.append(time.monotonic())
        self.say(f"committed {number}")

    def _produce(self, m: Any) -> None:
        headers = [*(m.headers() or []), (EVENT_ID, event_id(m.topic(), m.partition(), m.offset()))]
        while True:
            try:
                self.producer.produce(
                    self.target,
                    value=m.value(),
                    key=copy_key(m.value(), self.key_fields),
                    headers=headers,
                )
                self.producer.poll(0)
                return
            except BufferError:
                self.producer.poll(0.1)

    def _commit(self) -> None:
        while True:
            try:
                self.producer.commit_transaction(CALL_S)
                return
            except ck.KafkaException as exc:
                error = exc.args[0]
                if not error.retriable() or error.txn_requires_abort() or error.fatal():
                    raise
                self.trouble.append(f"commit_transaction: {error.name()}, retried")

    def _recover(self, step: str, error: Any) -> None:
        if error.txn_requires_abort() and not error.fatal():
            try:
                self.producer.abort_transaction(CALL_S)
                self.trouble.append(f"{step}: {error.name()}, aborted")
                self._rewind()
                return
            except ck.KafkaException as exc:
                self.trouble.append(f"{step}: {error.name()}, abort: {exc.args[0].name()}")
        else:
            self.trouble.append(f"{step}: {error.name()}, new producer")
        self._new_producer()
        self._rewind()

    def _rewind(self) -> None:
        """Back to the committed offsets of the group: what the last commit that took holds."""
        assigned = self.consumer.assignment()
        if not assigned:
            return
        for attempt in range(10):
            try:
                committed = self.consumer.committed(assigned, CALL_S)
                break
            except ck.KafkaException as exc:
                self.trouble.append(f"committed: {exc.args[0].name()}")
                if attempt == 9:
                    raise
                time.sleep(1)
        for p in committed:
            offset = p.offset if p.offset >= 0 else ck.OFFSET_BEGINNING
            self.consumer.seek(ck.TopicPartition(p.topic, p.partition, offset))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", required=True)
    parser.add_argument("--group", required=True)
    parser.add_argument("--sources", required=True, help="comma-separated topics")
    parser.add_argument("--target", required=True)
    parser.add_argument("--key-fields", required=True, help="comma-separated fields")
    parser.add_argument("--txn-id", required=True)
    parser.add_argument("--hold-s", type=float, default=0.0)
    args = parser.parse_args()

    def say(line: str) -> None:
        print(line, flush=True)

    loop = CopyLoop(
        args.bootstrap,
        args.group,
        args.sources.split(","),
        args.target,
        args.key_fields.split(","),
        args.txn_id,
        hold_s=args.hold_s,
        say=say,
    )

    def until_stop() -> None:
        for line in sys.stdin:
            if line.strip() == "stop":
                break
        loop.stop()

    threading.Thread(target=until_stop, daemon=True).start()
    loop.run()
    print(f"stopped {loop.copied} {json.dumps(loop.trouble)}", flush=True)


if __name__ == "__main__":
    main()

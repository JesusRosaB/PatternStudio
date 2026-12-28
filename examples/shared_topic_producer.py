"""Send events of several streams to one shared events topic, without the API.

``pip install "confluent-kafka>=2.4,<2.16"``; nothing else of PatternStudio is needed. The events
come from standard input, one JSON object per line::

    {"stream": "order", "event": {"order_id": "A-1", "total": 30}}
    {"stream": "payment", "event": {"order_id": "A-1", "paid": true}}

    python shared_topic_producer.py 127.0.0.1:29092 patternstudio.events order_id < events.jsonl

The third argument is the event key fields, separated by commas: the same ones, in the same order,
as ``PATTERNSTUDIO_API_EVENT_KEY_FIELDS`` of the API. The workers read the topic with
``--shared-events``.

Three things must be as in the API, or rules miss events and nothing reports it: the header that
names the stream, the bytes of the key (:func:`event_key`) and the partitioner.
``SharedTopicProducer.java`` is the same program in Java. The guide is "Several streams in one
topic" in ``docs/runtime.md``.
"""

from __future__ import annotations

import json
import sys
from collections.abc import Sequence
from typing import Any

from confluent_kafka import KafkaException, Producer

STREAM_HEADER = "patternstudio-stream"


def event_key(event: dict[str, Any], fields: Sequence[str]) -> bytes:
    """The message key. One text is sent as it is; anything else, and several fields, as JSON."""
    if not fields:
        return b"all"
    parts = [_key_part(event.get(name)) for name in fields]  # a missing field counts as null
    if len(parts) > 1:
        text = json.dumps(parts, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    elif isinstance(parts[0], str) and parts[0]:
        text = parts[0]
    else:
        text = json.dumps(parts[0], ensure_ascii=False, allow_nan=False)
    return text.encode()


def _key_part(value: Any) -> Any:
    """``1``, ``1.0`` and ``true`` are one key for the engine, so they must be one here."""
    if isinstance(value, bool) or (isinstance(value, float) and value.is_integer()):
        return int(value)
    if value is None or isinstance(value, str | int | float):
        return value
    raise ValueError("a key field must be a text, a number, true, false or null")


def make_producer(bootstrap: str) -> Producer:
    return Producer(
        {
            "bootstrap.servers": bootstrap,
            "partitioner": "consistent",  # CRC32 of the key, as the API
            "enable.idempotence": True,  # a retry neither repeats events nor changes their order
        }
    )


def send(
    producer: Producer,
    topic: str,
    stream: str,
    event: dict[str, Any],
    key_fields: Sequence[str],
    failed: list[str],
) -> None:
    """Queue one event. What the broker does not confirm is added to ``failed``."""

    def report(err: Any, _: Any) -> None:
        if err is not None:
            failed.append(err.str())

    key = event_key(event, key_fields)
    value = json.dumps(event, ensure_ascii=False, allow_nan=False).encode()
    while True:
        try:
            producer.produce(
                topic, key=key, value=value, headers={STREAM_HEADER: stream}, on_delivery=report
            )
            break
        except BufferError:  # the local queue is full
            producer.poll(0.1)
    producer.poll(0)


def main(args: Sequence[str]) -> int:
    if len(args) != 3:
        print("usage: shared_topic_producer.py BOOTSTRAP TOPIC KEY_FIELDS", file=sys.stderr)
        return 2
    bootstrap, topic, names = args
    key_fields = [name.strip() for name in names.split(",") if name.strip()]
    producer = make_producer(bootstrap)
    failed: list[str] = []
    sent = 0
    try:
        for line in sys.stdin.buffer:
            if line.strip():
                record = json.loads(line)
                send(producer, topic, record["stream"], record["event"], key_fields, failed)
                sent += 1
    finally:
        producer.flush()  # ends when each event was confirmed, or has failed
    if failed:
        print(f"{len(failed)} of {sent} events were not stored: {failed[0]}", file=sys.stderr)
        return 1
    print(f"{sent} events stored")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv[1:]))
    except KafkaException as exc:
        print(f"error: {exc}", file=sys.stderr)
        sys.exit(1)

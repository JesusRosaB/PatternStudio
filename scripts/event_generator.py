"""Sends numbered events at a steady rate and writes down the answer for each.

    python scripts/event_generator.py --target api --url http://127.0.0.1:8000 --rate 200
        --seconds 3600 --streams orders,payments --journal journal.jsonl
    python scripts/event_generator.py --target kafka --bootstrap 127.0.0.1:29092 ...

Each event is ``{"run", "number", <key field>: "k7", "type", "amount"}``. The journal gets one JSON
line per event: ``run``, ``number``, ``stream``, ``key``, ``outcome`` and ``time`` (epoch ms when
it was sent). ``outcome`` is ``stored`` (confirmed: it must be in the events topic), ``refused``
or ``unknown`` (no answer: it may or may not be there). ``compare_alerts.py`` reads the journal.

It prints how many events had each outcome and the rate it reached, and fails (exit code 1) if the
journal does not hold every event, if a request thread failed, or if nothing was stored.

The API token is read from ``PATTERNSTUDIO_API_TOKEN``. With ``--target kafka`` the records go to
the topic directly, with the stream header and the key and partitioner of the API; connections with
TLS or SASL take ``--kafka-config-file`` or ``PATTERNSTUDIO_KAFKA_*``.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import random
import sys
import threading
import time
import uuid
from collections import Counter
from collections.abc import Callable, Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import Any, Protocol, TextIO

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))

from patternstudio.api.kafka_backend import event_key
from patternstudio.runtime.kafka_config import connection_config

STREAM_HEADER = "patternstudio-stream"
TOKEN_VARIABLE = "PATTERNSTUDIO_API_TOKEN"
TYPES = ("login", "order", "pay", "transfer", "logout")
TICK_S = 0.1
MAX_BATCH = 500
IN_FLIGHT = 16  # requests of the API target at the same time
REQUEST_TIMEOUT_S = 40.0  # above the 30 s that the API may take to answer
FLUSH_S = 60.0

Item = tuple[int, str, dict[str, Any]]  # (number, key, event)
Done = Callable[[int, str], None]


class GeneratorError(Exception):
    """The journal cannot be trusted."""


@dataclass(frozen=True)
class Result:
    total: int
    rate: float  # events a second that were handed to the target
    counts: Counter[str]


class Target(Protocol):
    def send(self, stream: str, batch: list[Item], done: Done) -> None:
        """Send ``batch``; ``done(number, outcome)`` is called once for each event, then or
        later, and at the latest by :meth:`close`."""
        ...

    def close(self) -> None: ...


def api_outcomes(status: int, body: Any, size: int) -> list[str]:
    """The outcome of each of ``size`` events from the answer to their request."""
    body = body if isinstance(body, dict) else {}
    if status == 202:
        failed = set(body.get("failed", ()))
        rejected = {item["index"] for item in body.get("rejected", ())}
        return [
            "unknown" if i in failed else "refused" if i in rejected else "stored"
            for i in range(size)
        ]
    error = body.get("error")
    details = error.get("details") if isinstance(error, dict) else None
    if status == 503 and isinstance(details, dict) and "failed" in details:
        unsure = set(details["failed"])
        return ["unknown" if i in unsure else "refused" for i in range(size)]
    return ["refused" if 400 <= status < 500 else "unknown"] * size


class ApiTarget:
    """``POST /v2/events``, a few requests at the same time so that a slow one does not stop
    the others."""

    def __init__(self, url: str, token: str) -> None:
        import httpx

        self._http = httpx.Client(
            base_url=url.rstrip("/"),
            headers={"Authorization": f"Bearer {token}"},
            timeout=REQUEST_TIMEOUT_S,
        )
        self._pool = ThreadPoolExecutor(IN_FLIGHT)
        self._free = threading.BoundedSemaphore(IN_FLIGHT)
        self._errors: list[BaseException] = []

    def send(self, stream: str, batch: list[Item], done: Done) -> None:
        self._free.acquire()
        self._check()
        self._pool.submit(self._post, stream, batch, done).add_done_callback(self._ended)

    def _ended(self, future: Future[None]) -> None:
        error = future.exception()
        if error is not None:
            self._errors.append(error)

    def _check(self) -> None:
        if self._errors:
            error = self._errors[0]
            text = f"a request thread failed: {type(error).__name__}: {error}"
            raise GeneratorError(text) from error

    def _post(self, stream: str, batch: list[Item], done: Done) -> None:
        try:
            try:
                response = self._http.post(
                    "/v2/events", json={"stream": stream, "events": [e for _, _, e in batch]}
                )
                try:
                    body = response.json()
                except ValueError:
                    body = None
                outcomes = api_outcomes(response.status_code, body, len(batch))
            except Exception:  # noqa: BLE001 - no usable answer: it may be stored
                outcomes = ["unknown"] * len(batch)
            for (number, _, _), outcome in zip(batch, outcomes, strict=True):
                done(number, outcome)
        finally:
            self._free.release()

    def close(self) -> None:
        self._pool.shutdown(wait=True)
        self._http.close()
        self._check()


class KafkaTarget:
    """Produces to the events topic; an event is stored once its delivery report says so."""

    def __init__(self, producer: Any, topic: str, key_field: str) -> None:
        self._producer = producer
        self._topic = topic
        self._key_field = key_field
        self._pending: dict[int, Done] = {}

    def send(self, stream: str, batch: list[Item], done: Done) -> None:
        for number, _, event in batch:
            self._pending[number] = done
            try:
                self._produce(stream, number, event)
            except Exception:  # noqa: BLE001 - not even queued
                self._finish(number, "refused")
        self._producer.poll(0)

    def _produce(self, stream: str, number: int, event: dict[str, Any]) -> None:
        produce = partial(
            self._producer.produce,
            self._topic,
            key=event_key(event, [self._key_field]),
            value=json.dumps(event, separators=(",", ":")).encode(),
            headers=[(STREAM_HEADER, stream.encode())],
            on_delivery=partial(self._report, number),
        )
        try:
            produce()
        except BufferError:  # the local queue is full
            self._producer.poll(1.0)
            produce()

    def _report(self, number: int, err: Any, message: Any) -> None:
        self._finish(number, "stored" if err is None else "unknown")

    def _finish(self, number: int, outcome: str) -> None:
        done = self._pending.pop(number, None)
        if done is not None:
            done(number, outcome)

    def close(self) -> None:
        self._producer.flush(FLUSH_S)
        for number in list(self._pending):
            self._finish(number, "unknown")


def generate(
    target: Target,
    journal: TextIO,
    *,
    rate: float,
    seconds: float,
    streams: Sequence[str],
    run: str,
    keys: int = 100,
    key_field: str = "user",
    rng: random.Random | None = None,
    monotonic: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> Result:
    """Send ``rate * seconds`` events, ``rate`` a second, and journal the outcome of each."""
    rng = rng or random.Random()
    total = int(rate * seconds)
    counts: Counter[str] = Counter()
    lock = threading.Lock()
    sent: dict[int, tuple[str, str, int]] = {}  # number -> (stream, key, time)

    def done(number: int, outcome: str) -> None:
        with lock:
            stream, key, at = sent.pop(number)
            line = {"run": run, "number": number, "stream": stream, "key": key,
                    "outcome": outcome, "time": at}  # fmt: skip
            journal.write(json.dumps(line) + "\n")
            journal.flush()
            counts[outcome] += 1

    start = monotonic()
    number = 0
    try:
        while number < total:
            due = min(total, int((monotonic() - start) * rate))
            last = min(due, number + MAX_BATCH)
            batches: dict[str, list[Item]] = {}
            for n in range(number + 1, last + 1):
                key = f"k{rng.randrange(keys)}"
                event = {
                    "run": run,
                    "number": n,
                    key_field: key,
                    "type": rng.choice(TYPES),
                    "amount": rng.randrange(1, 1000),
                }
                batches.setdefault(streams[rng.randrange(len(streams))], []).append((n, key, event))
            number = max(number, last)
            for stream, batch in batches.items():
                at = time.time_ns() // 1_000_000
                with lock:
                    sent.update({n: (stream, key, at) for n, key, _ in batch})
                target.send(stream, batch, done)
            if number >= due:
                sleep(TICK_S)
    except BaseException:
        with contextlib.suppress(Exception):  # the first error is the one to report
            target.close()
        raise
    elapsed = max(monotonic() - start, TICK_S)
    target.close()
    written = sum(counts.values())
    if written != total or sent:
        raise GeneratorError(f"the journal holds {written} of {total} events")
    return Result(total, round(total / elapsed, 1), counts)


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    p.add_argument("--target", required=True, choices=("api", "kafka"))
    p.add_argument("--rate", required=True, type=float, help="events a second")
    p.add_argument("--seconds", required=True, type=float)
    p.add_argument("--streams", default="default", help="comma separated")
    p.add_argument("--journal", required=True, type=Path, metavar="FILE")
    p.add_argument("--url", default="http://127.0.0.1:8000", help="of the API")
    p.add_argument("--bootstrap", help="of Kafka")
    p.add_argument("--events-topic", default="patternstudio.events")
    p.add_argument("--kafka-config-file", default=None, metavar="FILE")
    p.add_argument("--key-field", default="user")
    p.add_argument("--keys", type=int, default=100, help="different key values")
    return p


def _target(parser: argparse.ArgumentParser, args: argparse.Namespace) -> Target:
    if args.target == "api":
        token = os.environ.get(TOKEN_VARIABLE, "")
        if not token:
            parser.error(f"set {TOKEN_VARIABLE}")
        return ApiTarget(args.url, token)
    if not args.bootstrap:
        parser.error("--target kafka needs --bootstrap")
    from confluent_kafka import Producer

    conf = {
        **connection_config(args.kafka_config_file),
        "bootstrap.servers": args.bootstrap,
        "acks": "all",
        "enable.idempotence": True,
        "partitioner": "consistent",  # as the API
    }
    return KafkaTarget(Producer(conf), args.events_topic, args.key_field)


def main(argv: Sequence[str] | None = None, *, target: Target | None = None) -> int:
    parser = _parser()
    args = parser.parse_args(argv)
    streams = [s for s in args.streams.split(",") if s]
    if args.rate <= 0 or args.seconds <= 0 or args.keys < 1 or not streams:
        parser.error("--rate, --seconds, --keys and --streams must not be empty or zero")
    target = target or _target(parser, args)
    run = uuid.uuid4().hex[:12]
    try:
        with args.journal.open("a", encoding="utf-8") as journal:
            result = generate(
                target, journal, rate=args.rate, seconds=args.seconds, streams=streams, run=run,
                keys=args.keys, key_field=args.key_field,
            )  # fmt: skip
    except (GeneratorError, OSError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    print(json.dumps({"run": run, "total": result.total, "rate": result.rate, **result.counts}))
    if not result.counts["stored"]:
        print("error: nothing was stored", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""Command line of the runtime: ``python -m patternstudio.runtime worker ...``.

Example::

    python -m patternstudio.runtime worker --bootstrap kafka:9092 \\
        --events sensors=default --events alarms=alarms --state-dir /state \\
        --event-time --max-out-of-orderness-ms 2000 --metrics-port 9100

It builds a :class:`~patternstudio.runtime.kafka.KafkaSource` (group ``--group``, every
``--events`` topic), a :class:`~patternstudio.runtime.kafka.KafkaRuleFeed`, a
:class:`~patternstudio.runtime.kafka.KafkaSink` wrapped in a
:class:`~patternstudio.runtime.sinks.DedupSink` and a
:class:`~patternstudio.runtime.snapshot.FileSnapshotStore` in ``--state-dir``, then runs a
:class:`~patternstudio.runtime.worker.Worker` until SIGINT or SIGTERM, after which it
checkpoints every owned partition (flush, save, commit) and leaves the group.

The rule feed is caught up **before** the event consumer is created, so the consumer joins
its group only when the worker is ready to poll it (no ``max.poll.interval.ms`` risk while
the rules are read). ``--lateness-ms`` is an alias of ``--max-out-of-orderness-ms`` (the
event-time watermark bound; per-rule ``allowed_lateness_ms`` lives in the rules).
**``--idle-timeout-ms`` hazard (backfill / lag):** with it, a partition that delivered no
event for that much wall-clock time gets a watermark derived from the clock (``now - idle -
bound - 1``). If the worker lags (a large backlog, a backfill of historical data, other
partitions filling every poll), a partition may look idle while old events are still queued;
once its watermark has jumped to "now", those events are dropped as late. Leave it unset for
backfills and whenever consumer lag can exceed the timeout.

Snapshots are local files: give every worker the **same** (shared) state directory so a
partition's new owner finds the previous owner's snapshot (see ``docker-compose.runtime.yml``).

Exit codes: ``0`` clean stop (signal), ``1`` runtime failure (e.g. a fatal consumer error,
see the log), ``2`` invalid arguments, ``3`` the ``kafka`` extra is missing
(``pip install patternstudio[kafka]``).
"""

from __future__ import annotations

import argparse
import logging
import signal
import sys
import threading
import time
from collections.abc import Callable, Sequence
from typing import Any

from patternstudio.runtime.clock import Clock, SystemClock
from patternstudio.runtime.contracts import RuleUpdate
from patternstudio.runtime.metrics_http import MetricsServer
from patternstudio.runtime.sinks import DedupSink
from patternstudio.runtime.snapshot import FileSnapshotStore
from patternstudio.runtime.watermark import EventTimeWatermark, WatermarkPolicy
from patternstudio.runtime.worker import Worker, WorkerConfig

logger = logging.getLogger("patternstudio.runtime.cli")

EXIT_OK = 0
EXIT_FAILURE = 1
EXIT_USAGE = 2
EXIT_NO_KAFKA = 3


def parse_events(values: Sequence[str]) -> dict[str, str]:
    """``["topic=stream", ...]`` -> ``{topic: stream}``; ``ValueError`` if malformed or a
    topic repeats."""
    out: dict[str, str] = {}
    for value in values:
        topic, sep, stream = value.partition("=")
        topic, stream = topic.strip(), stream.strip()
        if not sep or not topic or not stream:
            raise ValueError(f"--events expects topic=stream, got {value!r}")
        if topic in out:
            raise ValueError(f"topic {topic!r} given twice in --events")
        out[topic] = stream
    return out


def parse_key_values(values: Sequence[str] | None, option: str) -> dict[str, str]:
    """``["key=value", ...]`` -> dict (librdkafka properties); ``ValueError`` if malformed."""
    out: dict[str, str] = {}
    for value in values or ():
        key, sep, val = value.partition("=")
        if not sep or not key.strip():
            raise ValueError(f"{option} expects key=value, got {value!r}")
        out[key.strip()] = val.strip()
    return out


def _non_negative(text: str) -> int:
    value = int(text)
    if value < 0:
        raise argparse.ArgumentTypeError(f"must be >= 0, got {value}")
    return value


def _positive(text: str) -> int:
    value = int(text)
    if value <= 0:
        raise argparse.ArgumentTypeError(f"must be > 0, got {value}")
    return value


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m patternstudio.runtime")
    sub = parser.add_subparsers(dest="command", required=True)
    w = sub.add_parser("worker", help="run a worker over Kafka")
    w.add_argument("--bootstrap", required=True, help="Kafka bootstrap servers HOST:PORT[,...]")
    w.add_argument(
        "--events",
        action="append",
        required=True,
        metavar="TOPIC=STREAM",
        help="event topic and the engine stream its events belong to (repeatable)",
    )
    w.add_argument("--state-dir", required=True, help="snapshot directory (shared by workers)")
    w.add_argument("--group", default="patternstudio-worker", help="consumer group id")
    w.add_argument("--rules-topic", default="patternstudio.rules")
    w.add_argument("--alerts-topic", default="patternstudio.alerts")
    w.add_argument("--event-time", action="store_true", help="event-time watermark")
    w.add_argument(
        "--max-out-of-orderness-ms", type=_non_negative, default=None, help="event-time bound"
    )
    w.add_argument(
        "--lateness-ms", type=_non_negative, default=None, help="alias of the previous option"
    )
    w.add_argument(
        "--idle-timeout-ms",
        type=_positive,
        default=None,
        help="event-time idle rule; unsafe for backfills/lagging consumers (see module doc)",
    )
    w.add_argument("--state-ttl-ms", type=_positive, default=None)
    w.add_argument("--snapshot-every-events", type=_positive, default=1000)
    w.add_argument("--snapshot-every-ms", type=_positive, default=5000)
    w.add_argument("--poll-max", type=_positive, default=500)
    w.add_argument("--strict", action="store_true", help="engine strict mode (fail fast)")
    w.add_argument("--metrics-port", type=_non_negative, default=None)
    w.add_argument("--metrics-host", default="0.0.0.0")
    w.add_argument("--metrics-interval-ms", type=_positive, default=5000)
    w.add_argument(
        "--consumer-config",
        action="append",
        metavar="KEY=VALUE",
        help="extra librdkafka property of the event consumer (repeatable)",
    )
    w.add_argument(
        "--producer-config",
        action="append",
        metavar="KEY=VALUE",
        help="extra librdkafka property of the alerts producer (repeatable)",
    )
    w.add_argument("--log-level", default="INFO")
    return parser


def build_config(args: argparse.Namespace) -> WorkerConfig:
    """The :class:`WorkerConfig` of parsed ``worker`` arguments (``ValueError`` if invalid)."""
    topics = parse_events(args.events)
    bound = args.max_out_of_orderness_ms
    if args.lateness_ms is not None:
        if bound is not None and bound != args.lateness_ms:
            raise ValueError("--lateness-ms and --max-out-of-orderness-ms disagree")
        bound = args.lateness_ms
    kwargs: dict[str, Any] = {}
    if args.event_time:
        policy: WatermarkPolicy = EventTimeWatermark(
            max_out_of_orderness_ms=0 if bound is None else bound,
            idle_timeout_ms=args.idle_timeout_ms,
        )
        kwargs["watermark"] = policy
    elif bound is not None or args.idle_timeout_ms is not None:
        raise ValueError(
            "--max-out-of-orderness-ms/--lateness-ms/--idle-timeout-ms need --event-time"
        )
    return WorkerConfig(
        topics=topics,
        state_ttl_ms=args.state_ttl_ms,
        snapshot_every_events=args.snapshot_every_events,
        snapshot_every_ms=args.snapshot_every_ms,
        poll_max=args.poll_max,
        strict=args.strict,
        metrics_interval_ms=args.metrics_interval_ms,
        **kwargs,
    )


class _PrefetchedFeed:
    """Returns the updates read while catching up first, then delegates to ``feed``."""

    def __init__(self, feed: Any, updates: list[RuleUpdate]) -> None:
        self._feed = feed
        self._buffer = updates

    def poll(self) -> list[RuleUpdate]:
        buffered, self._buffer = self._buffer, []
        return buffered + list(self._feed.poll())

    def caught_up(self) -> bool:
        return not self._buffer and bool(self._feed.caught_up())


def run(
    args: argparse.Namespace,
    stop: Callable[[], bool],
    *,
    consumer_factory: Any = None,
    producer_factory: Any = None,
    clock: Clock | None = None,
    idle_sleep: Callable[[float], None] | None = None,
) -> int:
    """Run the ``worker`` command until ``stop()``; returns the exit code (see module doc).
    The factories replace the confluent-kafka clients (tests)."""
    try:
        config = build_config(args)
        consumer_config = parse_key_values(args.consumer_config, "--consumer-config")
        producer_config = parse_key_values(args.producer_config, "--producer-config")
    except (ValueError, TypeError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_USAGE
    from patternstudio.runtime.kafka import (
        KafkaRuleFeed,
        KafkaSink,
        KafkaSource,
        KafkaUnavailableError,
    )

    sleep = time.sleep if idle_sleep is None else idle_sleep
    try:
        feed = KafkaRuleFeed(args.bootstrap, args.rules_topic, consumer_factory=consumer_factory)
        kafka_sink = KafkaSink(
            args.bootstrap,
            args.alerts_topic,
            config=producer_config,
            producer_factory=producer_factory,
        )
    except KafkaUnavailableError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_NO_KAFKA
    except ValueError as exc:  # invalid client configuration
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_USAGE
    store = FileSnapshotStore(args.state_dir)
    source: Any = None
    server: MetricsServer | None = None
    worker: Worker | None = None
    code = EXIT_OK
    try:
        prefetched: list[RuleUpdate] = []
        while not stop():
            prefetched.extend(feed.poll())
            if feed.caught_up():
                break
            sleep(0.05)
        else:
            return EXIT_OK
        logger.info("rule feed caught up (%d updates); joining group %r", len(prefetched), args.group)  # fmt: skip
        source = KafkaSource(
            args.bootstrap,
            args.group,
            list(config.topics),
            config=consumer_config,
            consumer_factory=consumer_factory,
        )
        worker = Worker(
            source,
            _PrefetchedFeed(feed, prefetched),
            DedupSink(kafka_sink),
            store,
            SystemClock() if clock is None else clock,
            config,
        )
        if args.metrics_port is not None:
            worker.publish_metrics()
            w = worker
            server = MetricsServer(lambda: w.metrics_text, args.metrics_host, args.metrics_port)
            server.start()
            logger.info("metrics on http://%s:%d/metrics", args.metrics_host, server.port)
        worker.run(stop, idle_sleep=idle_sleep)  # checkpoints every partition at the end
    except Exception:
        logger.exception("worker failed")
        code = EXIT_FAILURE
        if source is not None:  # no checkpoint of possibly inconsistent state on close
            source.on_rebalance(lambda tps: None, lambda tps: None)
    finally:
        if server is not None:
            server.stop()
        for close in (
            getattr(source, "close", None),
            kafka_sink.close,
            feed.close,
        ):
            if close is None:
                continue
            try:
                close()
            except Exception:
                logger.warning("close failed", exc_info=True)
                code = code or EXIT_FAILURE
    return code


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)  # exits with 2 on invalid arguments
    logging.basicConfig(
        level=getattr(logging, str(args.log_level).upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    stopping = threading.Event()

    def _on_signal(signum: int, frame: object) -> None:
        logger.info("signal %d: stopping after the current step", signum)
        stopping.set()

    for name in ("SIGINT", "SIGTERM"):
        sig = getattr(signal, name, None)
        if sig is not None:
            signal.signal(sig, _on_signal)
    return run(args, stopping.is_set)


if __name__ == "__main__":
    sys.exit(main())

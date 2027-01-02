"""Command line of the runtime: ``python -m patternstudio.runtime worker ...``.

Example::

    python -m patternstudio.runtime worker --bootstrap kafka:9092 \\
        --events sensors=default --state-dir /state \\
        --event-time --max-out-of-orderness-ms 2000 --metrics-port 9100

It builds a :class:`~patternstudio.runtime.kafka.KafkaSource` (group ``--group``, every
``--events`` and ``--shared-events`` topic), a
:class:`~patternstudio.runtime.kafka.KafkaRuleFeed`, a
:class:`~patternstudio.runtime.kafka.KafkaSink` wrapped in a
:class:`~patternstudio.runtime.sinks.DedupSink` and a snapshot store
(:class:`~patternstudio.runtime.kafka_state.KafkaSnapshotStore` in ``--state-topic`` or
:class:`~patternstudio.runtime.snapshot.FileSnapshotStore` in ``--state-dir``), then runs a
:class:`~patternstudio.runtime.worker.Worker` until SIGINT, SIGTERM (or SIGBREAK on Windows),
after which it checkpoints every owned partition (flush, save, commit) and leaves the group.

**Kafka options.** What every client needs to connect (TLS, SASL) comes from
``PATTERNSTUDIO_KAFKA_*`` variables or ``--kafka-config-file``
(:mod:`patternstudio.runtime.kafka_config`), so that no password is on the command line. Extra
librdkafka properties of one client go through ``--consumer-config`` (events), ``--rules-config``
(rule feed) and ``--producer-config`` (alerts and dead letters), ``KEY=VALUE``, and win.

**Refused events** (not JSON, a bad timestamp, one too far ahead) are counted and skipped.
With ``--dead-letter-topic`` they are also kept in that topic, with the reason in a header.

**Time markers.** Without ``--event-time``, and once the events topic has append times
(``message.timestamp.type=LogAppendTime``), the worker writes a record without a value to a quiet
partition when an absence is due there (:mod:`patternstudio.runtime.markers`). It needs the
permission ``Write`` on the events topic for that, and connects as the other producers do. Before it
joins its group it reads the setting of each events topic, warns if that is ``CreateTime``, and
writes one marker otherwise: exit code 1 if it is refused
(:mod:`patternstudio.runtime.topic_checks`).

**Lost brokers.** At the same moment it warns about each topic it uses that can stop or lose
records if one of three or more brokers is lost (its replicas and ``min.insync.replicas``), counts
them in the gauge ``topics_not_durable``. It starts all the same.

**Several topics.** ``--events`` can be repeated, but each topic is matched on its own: a rule
that needs events of two topics together (a sequence, a window, ``all_of``, a cooldown) is rejected
when it arrives (``rule_rejected`` and the log). Publish such events to one shared topic, or to one
topic of one stream and tell them apart by a field.

**Shared topics.** ``--shared-events TOPIC[=DEFAULT_STREAM]`` reads a topic that holds many streams,
which rules can then join. Each record names its stream in the header ``patternstudio-stream``, or,
if its producer cannot set headers, in the top-level field that ``--stream-field`` names; one that
does neither belongs to the default stream (``default``). A stream that ``--events`` names is
refused in a shared topic, unless it is the default stream there
(:mod:`patternstudio.runtime.worker`, Shared topics). Every worker of the group must have the same
options.

**Routed events** (R28). ``--routed-events CONFIG_TOPIC`` follows the routes and ``["meta"]`` of
the config topic of the API (Read and DescribeConfigs on it) and reads the routed topics of the
routes too, as shared topics: the routers copy into them the events of the rules that need another
key or several topics (``python -m patternstudio.runtime route``). Such a rule runs there and on no
other partition, every other rule on the events topics only (:mod:`patternstudio.runtime.topics`).
The worker joins its group once the config topic is read; a routed topic is joined and left while
it runs, as routes come and go (a rebalance each time). It writes time markers into quiet routed
partitions too, so it needs Write on them. With ``--rules-public-key`` only signed route records
count; ``["meta"]``, which says where a rule runs, is not signed. Every worker of a group needs the
same options: one without it runs the routed rules on the events topics, with the wrong key.

**Startup.** With ``--metrics-port`` the endpoint starts first: ``/healthz`` answers ``503``
with the status ``starting`` until the worker exists, then ``200`` (:mod:`.metrics_http`). The
rule feed is then caught up **before** the event consumer is created, so the consumer joins its
group only when the worker is ready to poll it (no ``max.poll.interval.ms`` risk while the rules
are read).
``--rules-catchup-timeout-s`` bounds that wait (default 0: wait forever; on timeout the
process exits 5). Metrics are rendered on the worker thread every ``--metrics-interval-ms``
only when ``--metrics-port`` is given.

**Event time.** ``--max-out-of-orderness-ms`` is the bound of the worker's event-time
watermark (``EventTimeWatermark``): how far behind the greatest seen event timestamp the
watermark trails, i.e. when absences/``within`` deadlines of a partition may fire. It is not
the per-rule ``allowed_lateness_ms`` (a rule field: how far behind the watermark an event may
still be accepted by that rule). ``--lateness-ms`` is a **deprecated** alias of
``--max-out-of-orderness-ms`` (a warning is logged when it is used).

**``--idle-timeout-ms`` hazard (backfill / lag):** with it, a partition that delivered no
event for that much wall-clock time gets a watermark derived from the clock (``now - idle -
bound - 1``). If the worker lags (a large backlog, a backfill of historical data, other
partitions filling every poll), a partition may look idle while old events are still queued;
once its watermark has jumped to "now", those events are dropped as late. Leave it unset for
backfills and whenever consumer lag can exceed the timeout.

**Backfill hazard (``auto.offset.reset=earliest``).** A partition without committed offset and
snapshot is read from the start of the retained log (see :mod:`patternstudio.runtime.kafka`):
a new ``--group`` replays the whole event history and re-alerts it. To start at the end, commit
the offsets of the group before its first start; ``auto.offset.reset=latest`` has no effect.

**Rules topic.** Rule versions are rules-topic offsets: after recreating the rules topic, stop
every worker and clear the state before restarting (see :mod:`patternstudio.runtime.kafka`).

**State.** A partition's new owner needs the snapshot of the previous one. ``--state-topic`` keeps
the snapshots in a compacted Kafka topic and suits workers on several machines; it must exist.
``--state-dir`` keeps them in files: then all workers of the group need the **same** directory. All
workers of a group must use the same option.

Engine strict mode (``WorkerConfig.strict``) is a test aid and is not exposed here.

**One major version in a group** (R36, design D9). Every Kafka client of a worker or a router says
``patternstudio-worker/<version>`` as its client id (:mod:`patternstudio.runtime.tier_guard`). At
the start, before it reads the rules, a worker asks its brokers for the members of ``--group``: if
one of them has a client id that does not begin with ``patternstudio-worker/<major>.`` (the workers
of 2.1 show ``rdkafka``), it exits 1 and names them. Stop every worker of the older version first;
one that was killed stays a member for its session timeout. The question needs ``Describe`` on the
group, which ``Read`` gives; without an answer the log warns and the worker starts.

Exit codes: ``0`` clean stop (signal), ``1`` runtime failure (e.g. a fatal or unknown consumer
error; members of another major version in the group; the rules or the state topic missing,
unreadable for 60 s, or with settings that lose what it holds; an events topic that refuses time
markers; transactions that do not work; see the log), ``2`` invalid arguments, ``3`` the
``kafka`` extra is missing (``pip install patternstudio[kafka]``), ``4`` fatal alerts
producer error (:class:`~patternstudio.runtime.contracts.FatalSinkError`), ``5`` rule feed
catch-up timeout, ``6`` ended by the watchdog. All but ``2`` and ``3`` can go away by themselves:
let a supervisor start the worker again.

**Watchdog.** If one call hangs for ``--watchdog-s`` (120 s, or twice the ``session.timeout.ms`` if
that is more; 0 switches it off), the process ends with exit code 6
(:mod:`patternstudio.runtime.watchdog`). ``/healthz`` answers ``503`` with the reason ``no progress
for N s`` from half that time on.

**Metrics access.** ``--metrics-host`` beyond loopback needs ``--metrics-token-file`` (a bearer
token for ``/metrics`` and for the reasons of ``/healthz``) or ``--metrics-insecure``, else the
worker exits 2 (:func:`metrics_access`). ``--metrics-tls-cert`` with ``--metrics-tls-key`` serves
HTTPS.

**Signed rules.** With ``--rules-public-key FILE`` (PEM, at most twice, for a rotation) the worker
runs only rule records that carry a valid signature of one of these keys, a tombstone included
(:mod:`patternstudio.runtime.rule_signing`); any other record is skipped and counted
(``rule_records_invalid{reason="signature"}``). Without it every record is run, and the log says
once at the start that rules are not verified. A file that holds no Ed25519 public key, or a third
key, exits 2.

**Certificates.** The certificate files of the connection (``ssl.ca.location``,
``ssl.certificate.location``) and those of ``--certificate`` are read at each scrape: metric
``certificate_days_left{file=...}`` (:mod:`patternstudio.runtime.certificates`). Below 30 days the
log has a warning at the start and once a day, an error once one has expired.

``python -m patternstudio.runtime delete-state`` removes the snapshot of one partition from a state
topic.

``python -m patternstudio.runtime route --bootstrap ... --config-topic ...`` runs a router
(:mod:`patternstudio.runtime.router`, R28): it copies the events of the routes of the config topic
into the routed topics, in Kafka transactions, until SIGINT or SIGTERM (exit codes 0, 1, 2, 3 and 6
as above). It takes ``--rules-public-key``, ``--kafka-config-file``, ``--dead-letter-topic``, the
metrics options and ``--watchdog-s`` as a worker does.
"""

from __future__ import annotations

import argparse
import logging
import os
import signal
import ssl
import sys
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any

from patternstudio.engine.sequence import MAX_RUN_EVENTS_CAP
from patternstudio.runtime import tier_guard
from patternstudio.runtime.assignment import IdleMember, ask_group
from patternstudio.runtime.certificates import CertificateWatch, certificate_files
from patternstudio.runtime.clock import Clock, SystemClock
from patternstudio.runtime.contracts import FatalSinkError, RuleUpdate
from patternstudio.runtime.decode import DEFAULT_MAX_FUTURE_SKEW_MS
from patternstudio.runtime.event_dedup import DEFAULT_WINDOW_MS, MAX_KEYS
from patternstudio.runtime.health import Monitor
from patternstudio.runtime.kafka_config import (
    connection_config,
    connection_options,
    principal,
    refused_config,
)
from patternstudio.runtime.kafka_probe import KafkaProbe, ask_broker
from patternstudio.runtime.metrics import certificate_text
from patternstudio.runtime.metrics_http import (
    DEFAULT_METRICS_HOST,
    MetricsServer,
    check_address,
    is_loopback,
    read_token,
    tls_context,
)
from patternstudio.runtime.process_memory import default_state_limit
from patternstudio.runtime.routed_order import DEFAULT_MAX_HELD
from patternstudio.runtime.sinks import DedupSink
from patternstudio.runtime.snapshot import FileSnapshotStore, SnapshotStore
from patternstudio.runtime.streams import SharedTopic
from patternstudio.runtime.topics import RoutedTopics
from patternstudio.runtime.watchdog import DEFAULT_LIMIT_S, EXIT_STUCK, Watchdog
from patternstudio.runtime.watermark import EventTimeWatermark, WatermarkPolicy
from patternstudio.runtime.worker import Worker, WorkerConfig

if TYPE_CHECKING:
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

    from patternstudio.runtime.topic_checks import Describe

logger = logging.getLogger("patternstudio.runtime.cli")

EXIT_OK = 0
EXIT_FAILURE = 1
EXIT_USAGE = 2
EXIT_NO_KAFKA = 3
EXIT_SINK_FATAL = 4
EXIT_RULES_TIMEOUT = 5
__all__ = ["EXIT_STUCK", "build_config", "build_parser", "delete_state", "main", "run"]

STARTING_TEXT = "# patternstudio worker starting (rule feed catch-up)\n"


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


def parse_shared_events(
    values: Sequence[str] | None, stream_field: str | None = None
) -> dict[str, SharedTopic]:
    """``["topic", "topic=default_stream", ...]`` -> ``{topic: SharedTopic}``; ``ValueError`` if
    malformed or a topic repeats. ``stream_field`` is for all of them."""
    if stream_field is not None:
        stream_field = stream_field.strip()
        if not stream_field:
            raise ValueError("--stream-field must not be empty")
        if not values:
            raise ValueError("--stream-field needs --shared-events")
    out: dict[str, SharedTopic] = {}
    for value in values or ():
        topic, sep, stream = value.partition("=")
        topic = topic.strip()
        if not topic:
            raise ValueError(f"--shared-events expects topic or topic=stream, got {value!r}")
        if topic in out:
            raise ValueError(f"topic {topic!r} given twice in --shared-events")
        default = stream.strip() if sep else SharedTopic.default
        try:
            out[topic] = SharedTopic(default, stream_field)
        except ValueError as exc:
            raise ValueError(f"--shared-events {value!r}: {exc}") from None
    return out


def parse_key_values(values: Sequence[str] | None, option: str) -> dict[str, str]:
    """``["key=value", ...]`` -> dict (librdkafka properties); ``ValueError`` if malformed."""
    out: dict[str, str] = {}
    for value in values or ():
        key, sep, val = value.partition("=")
        if not sep or not key.strip():
            # without the value: these options can hold passwords
            raise ValueError(f"{option} expects key=value; one of its values has no key or no '='")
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


def _non_negative_float(text: str) -> float:
    value = float(text)
    if not value >= 0:
        raise argparse.ArgumentTypeError(f"must be >= 0, got {text}")
    return value


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m patternstudio.runtime")
    sub = parser.add_subparsers(dest="command", required=True)
    w = sub.add_parser("worker", help="run a worker over Kafka")
    w.add_argument("--bootstrap", required=True, help="Kafka bootstrap servers HOST:PORT[,...]")
    w.add_argument(
        "--events",
        action="append",
        metavar="TOPIC=STREAM",
        help="event topic and the engine stream its events belong to (repeatable; rules "
        "cannot correlate events of different topics)",
    )
    w.add_argument(
        "--shared-events",
        action="append",
        metavar="TOPIC[=DEFAULT_STREAM]",
        help="event topic that holds several streams, which rules can correlate: each record "
        "names its stream in the header patternstudio-stream, else it is of the default stream "
        "(default: default; repeatable). This or --events is required",
    )
    w.add_argument(
        "--stream-field",
        default=None,
        metavar="NAME",
        help="top-level field that names the stream of an event of the shared topics if its "
        "record has no header, for producers that cannot set one",
    )
    w.add_argument(
        "--routed-events",
        default=None,
        metavar="CONFIG_TOPIC",
        help="the config topic of the API (its --config-topic): also read the routed topics of its "
        "routes, into which the routers copy the events of the rules that need another key or "
        "several topics, and run those rules there and nowhere else (R28)",
    )
    w.add_argument(
        "--routed-max-wait-ms",
        type=_positive,
        default=300_000,
        metavar="MS",
        help="run a routed copy that waited this long for a source partition that says nothing, "
        "out of the order of its sources (metric routed_forced; default %(default)s)",
    )
    w.add_argument(
        "--routed-max-held",
        type=_positive,
        default=DEFAULT_MAX_HELD,
        metavar="N",
        help="routed copies that one partition holds back at most, waiting for the other sources; "
        "the oldest beyond that are run (metric routed_forced; default %(default)s)",
    )
    state = w.add_mutually_exclusive_group(required=True)
    state.add_argument(
        "--state-topic",
        help="compacted Kafka topic for the snapshots; the workers may run on several machines",
    )
    state.add_argument("--state-dir", help="snapshot directory, the same for all workers")
    w.add_argument("--group", default="patternstudio-worker", help="consumer group id")
    w.add_argument("--rules-topic", default="patternstudio.rules")
    w.add_argument(
        "--rules-public-key",
        type=Path,
        action="append",
        default=[],
        metavar="FILE",
        help="run only rule records that the API signed with the private key of this public key "
        "(PEM); give it twice during a rotation. Without it every record is run",
    )
    w.add_argument("--alerts-topic", default="patternstudio.alerts")
    w.add_argument(
        "--dead-letter-topic",
        default=None,
        help="topic that gets the events that cannot be processed (default: they are only counted)",
    )
    w.add_argument(
        "--kafka-config-file",
        default=None,
        metavar="FILE",
        help="key=value lines with connection options of every client (TLS, SASL); also from "
        "PATTERNSTUDIO_KAFKA_* variables, e.g. PATTERNSTUDIO_KAFKA_SASL_PASSWORD",
    )
    w.add_argument(
        "--rules-catchup-timeout-s",
        type=_non_negative_float,
        default=0.0,
        help="give up (exit 5) if the rule feed is not caught up after this long; 0 = never",
    )
    w.add_argument("--event-time", action="store_true", help="event-time watermark")
    w.add_argument(
        "--max-out-of-orderness-ms",
        type=_non_negative,
        default=None,
        help="event-time watermark bound: the watermark trails the greatest event timestamp "
        "seen by this much (not the per-rule allowed_lateness_ms)",
    )
    w.add_argument(
        "--lateness-ms",
        type=_non_negative,
        default=None,
        help="DEPRECATED alias of --max-out-of-orderness-ms",
    )
    w.add_argument(
        "--idle-timeout-ms",
        type=_positive,
        default=None,
        help="event-time idle rule; unsafe for backfills/lagging consumers (see module doc)",
    )
    w.add_argument(
        "--max-future-skew-ms",
        type=_non_negative,
        default=DEFAULT_MAX_FUTURE_SKEW_MS,
        help="skip events whose time is further ahead than this of the time at which the broker "
        "stored them, or of the clock if the topic has no append times (metric future_timestamps; "
        "default %(default)s)",
    )
    w.add_argument("--state-ttl-ms", type=_positive, default=None)
    w.add_argument(
        "--max-run-events-cap",
        type=_positive,
        default=MAX_RUN_EVENTS_CAP,
        help="most events that a repeating step without a max may hold in one open sequence, "
        "whatever max_run_events its rule states: a larger bound is clamped to this, and logged "
        "once per rule (an overflow is counted in run_overflow; default %(default)s)",
    )
    # the option of 2.1, named here: else argparse takes it as an abbreviation, without a word
    w.add_argument(
        "--max-run-events",
        type=_positive,
        default=None,
        help="DEPRECATED alias of --max-run-events-cap",
    )
    w.add_argument(
        "--event-dedup-window-ms",
        type=_positive,
        default=DEFAULT_WINDOW_MS,
        help="drop an event whose patternstudio-event-id was read in the same partition at most "
        "this long before, by the times of the records (metric event_repeats_dropped; default "
        "%(default)s)",
    )
    w.add_argument(
        "--event-dedup-max-keys",
        type=_positive,
        default=MAX_KEYS,
        help="most keys of such ids that the worker keeps over all its partitions; past it the "
        "oldest is forgotten (metric event_dedup_keys_shed, health warning event_dedup_shedding; "
        "default %(default)s)",
    )
    w.add_argument(
        "--max-state-bytes",
        type=_positive,
        default=None,
        help="most bytes that the engine state of all partitions may take, by its estimate; past "
        "it the keys updated longest ago are shed, their open windows and sequences lost (metric "
        "state_keys_shed, dead-letter incident state_shed, health warning state_shedding; "
        "default 60%% of the memory limit of the container, none without one)",
    )
    w.add_argument("--snapshot-every-events", type=_positive, default=1000)
    w.add_argument("--snapshot-every-ms", type=_positive, default=5000)
    w.add_argument(
        "--max-snapshot-bytes",
        type=_positive,
        default=256 * 1024 * 1024,  # MAX_SNAPSHOT_BYTES of kafka_state, which needs the kafka extra
        help="with --state-topic: the most a snapshot may unpack to (default 256 MiB)",
    )
    w.add_argument("--poll-max", type=_positive, default=500)
    w.add_argument("--metrics-port", type=_non_negative, default=None)
    w.add_argument(
        "--metrics-host",
        default=DEFAULT_METRICS_HOST,
        help="address of the metrics endpoint (default %(default)s; a container needs 0.0.0.0). "
        "Another address than loopback needs --metrics-token-file or --metrics-insecure",
    )
    w.add_argument(
        "--metrics-token-file",
        type=Path,
        default=None,
        metavar="FILE",
        help="a file with a bearer token that /metrics needs, and /healthz to say why (read at "
        "the start)",
    )
    w.add_argument(
        "--metrics-tls-cert",
        type=Path,
        default=None,
        metavar="FILE",
        help="serve the metrics over HTTPS with this certificate (and its chain), e.g. of "
        "make-certs.sh api; with --metrics-tls-key",
    )
    w.add_argument("--metrics-tls-key", type=Path, default=None, metavar="FILE")
    w.add_argument(
        "--metrics-insecure",
        action="store_true",
        help="allow a --metrics-host beyond loopback without a token: anyone who reaches it "
        "reads the metrics and why the worker is not healthy",
    )
    w.add_argument("--metrics-interval-ms", type=_positive, default=5000)
    w.add_argument(
        "--certificate",
        action="append",
        default=[],
        metavar="FILE",
        help="a certificate file to watch besides those of the connection (ssl.ca.location, "
        "ssl.certificate.location), e.g. that of the broker on this machine (repeatable): metric "
        "certificate_days_left, and a warning below 30 days",
    )
    for flag, what in (
        ("--consumer-config", "the event consumer"),
        ("--rules-config", "the rule feed consumer (e.g. security/SASL)"),
        (
            "--producer-config",
            "the producers of alerts and dead letters, and its connection for time markers",
        ),
    ):
        w.add_argument(
            flag,
            action="append",
            metavar="KEY=VALUE",
            help=f"extra librdkafka property of {what} (repeatable)",
        )
    w.add_argument(
        "--watchdog-s",
        type=_non_negative_float,
        default=None,
        help="end the process (exit 6) if one call hangs for this long, so that a supervisor "
        "starts it again; 0 = never (default: 120, or twice session.timeout.ms if that is more)",
    )
    w.add_argument("--log-level", default="INFO")
    d = sub.add_parser(
        "delete-state",
        help="remove the snapshot of one partition from a state topic (stop its workers first): "
        "its open sequences and windows are lost, and it goes on from the committed offset",
    )
    d.add_argument("--bootstrap", required=True, help="Kafka bootstrap servers HOST:PORT[,...]")
    d.add_argument("--state-topic", required=True)
    d.add_argument("--group", default="patternstudio-worker", help="consumer group id")
    d.add_argument("--topic", required=True, help="events topic")
    d.add_argument("--partition", required=True, type=_non_negative)
    d.add_argument("--kafka-config-file", default=None, metavar="FILE")
    d.add_argument("--log-level", default="INFO")
    _route_parser(sub)
    return parser


def _route_parser(sub: Any) -> None:
    r = sub.add_parser(
        "route",
        help="copy the events of the routes of the config topic into the routed topics, keyed by "
        "the key fields of each route, in Kafka transactions (R28)",
    )
    r.add_argument("--bootstrap", required=True, help="Kafka bootstrap servers HOST:PORT[,...]")
    r.add_argument(
        "--config-topic",
        required=True,
        help="the config topic of the API (--config-topic of the API), which holds the routes",
    )
    r.add_argument(
        "--group",
        default="patternstudio-router",
        help="consumer group of the routers; its offsets move with the copies",
    )
    r.add_argument(
        "--instance-id",
        default=None,
        help="this router in its group, for its transactional id <group>.<id> (default: host "
        "name and process id); two routers must not share one",
    )
    r.add_argument(
        "--transaction-timeout-ms",
        type=_positive,
        default=None,
        metavar="MS",
        help="the broker aborts a transaction of this router that is open for longer, so that a "
        "router that stands still does not hold back the readers of the routed topics for long "
        "(default: that of librdkafka, 60000)",
    )
    r.add_argument(
        "--consumer-config",
        action="append",
        metavar="KEY=VALUE",
        help="extra librdkafka property of the consumer of the sources, e.g. "
        "session.timeout.ms=10000 for a faster takeover (repeatable)",
    )
    r.add_argument(
        "--progress-margin-ms",
        type=_non_negative,
        default=1000,
        metavar="MS",
        help="how far the clocks of the routers and of the brokers may differ: a source that is "
        "read to its end lets the routed rules go on up to the wall time less this (default "
        "%(default)s)",
    )
    r.add_argument(
        "--rules-public-key",
        type=Path,
        action="append",
        default=[],
        metavar="FILE",
        help="copy only for route records that the API signed with the private key of this public "
        "key (PEM); give it twice during a rotation. Without it every route record is taken",
    )
    r.add_argument(
        "--dead-letter-topic",
        default=None,
        help="topic that gets the events that cannot be copied (default: they are only counted)",
    )
    r.add_argument(
        "--kafka-config-file",
        default=None,
        metavar="FILE",
        help="key=value lines with connection options (TLS, SASL); also from PATTERNSTUDIO_KAFKA_* "
        "variables",
    )
    r.add_argument("--metrics-port", type=_non_negative, default=None)
    r.add_argument("--metrics-host", default=DEFAULT_METRICS_HOST)
    r.add_argument("--metrics-token-file", type=Path, default=None, metavar="FILE")
    r.add_argument("--metrics-tls-cert", type=Path, default=None, metavar="FILE")
    r.add_argument("--metrics-tls-key", type=Path, default=None, metavar="FILE")
    r.add_argument("--metrics-insecure", action="store_true")
    r.add_argument(
        "--watchdog-s",
        type=_non_negative_float,
        default=DEFAULT_LIMIT_S,
        help="end the process (exit 6) if one call hangs for this long; 0 = never (default "
        "%(default)s)",
    )
    r.add_argument("--log-level", default="INFO")


def _watchdog_limit(args: argparse.Namespace, consumer_config: dict[str, str]) -> float | None:
    if args.watchdog_s is not None:
        return args.watchdog_s or None
    session_s = int(consumer_config.get("session.timeout.ms", "0")) / 1000
    return max(DEFAULT_LIMIT_S, 2 * session_s)


def delete_state(
    args: argparse.Namespace, *, consumer_factory: Any = None, producer_factory: Any = None
) -> int:
    """The ``delete-state`` command; returns the exit code."""
    from patternstudio.runtime.kafka import KafkaUnavailableError
    from patternstudio.runtime.kafka_state import KafkaSnapshotStore

    try:
        store = KafkaSnapshotStore(
            args.bootstrap,
            args.state_topic,
            args.group,
            config=connection_config(args.kafka_config_file),
            consumer_factory=consumer_factory,
            producer_factory=producer_factory,
        )
    except KafkaUnavailableError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_NO_KAFKA
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_USAGE
    what = f"snapshot of {args.topic}[{args.partition}], group {args.group!r}"
    try:
        found = store.forget(args.topic, args.partition)
    except Exception as exc:  # noqa: BLE001 - any client error
        print(f"error: the {what} was not deleted: {exc}", file=sys.stderr)
        return EXIT_FAILURE
    finally:
        store.close()
    if not found:
        print(f"error: there is no {what}", file=sys.stderr)
        return EXIT_FAILURE
    print(f"deleted the {what}")
    return EXIT_OK


def build_config(args: argparse.Namespace) -> WorkerConfig:
    """The :class:`WorkerConfig` of parsed ``worker`` arguments (``ValueError`` if invalid)."""
    topics = parse_events(args.events or ())
    shared_topics = parse_shared_events(args.shared_events, args.stream_field)
    if not topics and not shared_topics:
        raise ValueError("--events or --shared-events is required")
    cap = args.max_run_events_cap
    if args.max_run_events is not None:
        logger.warning(
            "--max-run-events is deprecated: use --max-run-events-cap. Each rule states its own "
            "bound (max_run_events); this is the most that the worker allows"
        )
        if cap not in (MAX_RUN_EVENTS_CAP, args.max_run_events):
            raise ValueError("--max-run-events and --max-run-events-cap disagree")
        cap = args.max_run_events
    bound = args.max_out_of_orderness_ms
    if args.lateness_ms is not None:
        logger.warning("--lateness-ms is deprecated: use --max-out-of-orderness-ms")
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
        shared_topics=shared_topics,
        state_ttl_ms=args.state_ttl_ms,
        max_run_events_cap=cap,
        max_future_skew_ms=args.max_future_skew_ms,
        event_dedup_window_ms=args.event_dedup_window_ms,
        event_dedup_max_keys=args.event_dedup_max_keys,
        max_state_bytes=(
            default_state_limit() if args.max_state_bytes is None else args.max_state_bytes
        ),
        routed_max_wait_ms=args.routed_max_wait_ms,
        routed_max_held=args.routed_max_held,
        snapshot_every_events=args.snapshot_every_events,
        snapshot_every_ms=args.snapshot_every_ms,
        poll_max=args.poll_max,
        metrics_interval_ms=args.metrics_interval_ms if args.metrics_port is not None else None,
        **kwargs,
    )


def _dead_letter_topic(args: argparse.Namespace, config: WorkerConfig) -> str | None:
    topic = args.dead_letter_topic
    if topic is None:
        return None
    if not topic.strip():
        raise ValueError("--dead-letter-topic must not be empty")
    if topic in {*config.events_topics, args.rules_topic, args.alerts_topic}:
        raise ValueError("--dead-letter-topic must be a topic of its own")
    return str(topic)


def _check_routed_events(args: argparse.Namespace, config: WorkerConfig) -> None:
    topic = args.routed_events
    if topic is None:
        return
    if not topic.strip():
        raise ValueError("--routed-events must name the config topic")
    others = {*config.events_topics, args.rules_topic, args.alerts_topic, args.state_topic}
    if topic in others or topic == args.dead_letter_topic:
        raise ValueError("--routed-events names the config topic of the API, a topic of its own")


def _check_state_topic(args: argparse.Namespace, config: WorkerConfig) -> None:
    topic = args.state_topic
    if topic is None:
        return
    if not topic.strip():
        raise ValueError("--state-topic must not be empty")
    others = {*config.events_topics, args.rules_topic, args.alerts_topic, args.dead_letter_topic}
    if topic in others:
        raise ValueError("--state-topic must be a topic of its own")


PROBE_TIMEOUT_S = 3.0
CONFIG_TIMEOUT_S = 5.0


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

    def authoritative(self) -> bool:
        return bool(self._feed.authoritative())

    def require(self, version: int) -> bool:
        return bool(self._feed.require(version))

    def last_version(self, rule_id: str) -> int | None:
        version: int | None = self._feed.last_version(rule_id)
        return version

    def metrics(self) -> dict[str, int]:
        metrics = getattr(self._feed, "metrics", None)
        return dict(metrics()) if callable(metrics) else {}

    @property
    def invalid_reasons(self) -> Mapping[str, int] | None:
        """Of the feed: the metric ``rule_records_invalid{reason}``."""
        reasons = getattr(self._feed, "invalid_reasons", None)
        return reasons if isinstance(reasons, Mapping) else None


def metrics_access(args: argparse.Namespace) -> tuple[str | None, ssl.SSLContext | None]:
    """The token and the TLS context of the metrics endpoint, from the options. Raises
    ``ValueError`` for a file that cannot be used, a certificate without its key, or an address
    beyond loopback without a token or ``--metrics-insecure``."""
    if (args.metrics_tls_cert is None) != (args.metrics_tls_key is None):
        raise ValueError("--metrics-tls-cert and --metrics-tls-key go together")
    if args.metrics_port is None:
        return None, None
    token = None if args.metrics_token_file is None else read_token(args.metrics_token_file)
    tls = (
        None
        if args.metrics_tls_cert is None
        else tls_context(args.metrics_tls_cert, args.metrics_tls_key)
    )
    check_address(args.metrics_host, token, args.metrics_insecure)
    return token, tls


def rules_public_keys(files: Sequence[Path]) -> list[Ed25519PublicKey]:
    """The keys of ``--rules-public-key``. Raises ``ValueError`` for more than two, or a file that
    holds no Ed25519 public key; ``ImportError`` without ``cryptography``."""
    if not files:
        return []
    from patternstudio.runtime.rule_signing import MAX_PUBLIC_KEYS, load_public_key, public_key_id

    if len(files) > MAX_PUBLIC_KEYS:
        raise ValueError(
            f"--rules-public-key is given {len(files)} times: at most {MAX_PUBLIC_KEYS}, the key "
            "before and the key after a rotation"
        )
    keys = [load_public_key(path) for path in files]
    if len({public_key_id(key) for key in keys}) < len(keys):
        raise ValueError("--rules-public-key names the same key twice")
    return keys


def run(
    args: argparse.Namespace,
    stop: Callable[[], bool],
    *,
    consumer_factory: Any = None,
    producer_factory: Any = None,
    clock: Clock | None = None,
    idle_sleep: Callable[[float], None] | None = None,
    monotonic: Callable[[], float] = time.monotonic,
    end_process: Callable[[int], object] = os._exit,
    read_config: Callable[[str], Mapping[str, str]] | None = None,
    describe: Describe | None = None,
    group_members: tier_guard.Describe | None = None,
) -> int:
    """Run the ``worker`` command until ``stop()``; returns the exit code (see module doc).
    The factories replace the confluent-kafka clients (tests), ``end_process`` what the watchdog
    calls, ``read_config`` what asks for the settings of the events topics, ``describe`` what asks
    for the replication of all topics, ``group_members`` what asks for the client ids of the
    members of the group (with a ``consumer_factory`` and without them nothing is checked)."""
    try:
        config = build_config(args)
        dead_letter_topic = _dead_letter_topic(args, config)
        _check_state_topic(args, config)
        _check_routed_events(args, config)
        shared = connection_config(args.kafka_config_file)
        consumer_config, rules_config, producer_config = (
            {**shared, **parse_key_values(values, option)}
            for values, option in (
                (args.consumer_config, "--consumer-config"),
                (args.rules_config, "--rules-config"),
                (args.producer_config, "--producer-config"),
            )
        )
        limit_s = _watchdog_limit(args, consumer_config)
        metrics_token, metrics_tls = metrics_access(args)
        public_keys = rules_public_keys(args.rules_public_key)
    except ImportError:
        print("error: --rules-public-key needs pip install patternstudio[kafka]", file=sys.stderr)
        return EXIT_NO_KAFKA
    except (ValueError, TypeError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_USAGE
    from patternstudio.runtime.kafka import (
        KafkaDeadLetter,
        KafkaRuleFeed,
        KafkaSink,
        KafkaSource,
        KafkaUnavailableError,
        _config_reader,
    )
    from patternstudio.runtime.kafka_markers import KafkaMarkerWriter
    from patternstudio.runtime.kafka_state import KafkaSnapshotStore
    from patternstudio.runtime.topic_checks import (
        ask_cluster,
        check_durability,
        check_events_topic,
    )

    clock = SystemClock() if clock is None else clock
    sleep = time.sleep if idle_sleep is None else idle_sleep
    configs = (shared, consumer_config, rules_config, producer_config)
    certificates = CertificateWatch(certificate_files(configs, args.certificate))
    watchdog = Watchdog(limit_s, end=end_process, tick_s=min(1.0, (limit_s or 1.0) / 10))
    stuck_limit_s = (limit_s or DEFAULT_LIMIT_S) / 2

    def stuck() -> str | None:
        stuck_s = watchdog.stuck_s
        return None if stuck_s < stuck_limit_s else f"no progress for {stuck_s:.0f} s"

    # the brokers' answer to a wrong password does not say whose it is
    logger.info("connecting to Kafka at %s as %s", args.bootstrap, principal(consumer_config))
    try:
        feed = KafkaRuleFeed(
            args.bootstrap,
            args.rules_topic,
            config=rules_config,
            consumer_factory=consumer_factory,
            public_keys=public_keys,
        )
        kafka_sink = KafkaSink(
            args.bootstrap,
            args.alerts_topic,
            config=producer_config,
            producer_factory=producer_factory,
            now_ms=clock.now_ms,
        )
        dead_letter = (
            None
            if dead_letter_topic is None
            else KafkaDeadLetter(
                args.bootstrap,
                dead_letter_topic,
                config=producer_config,
                producer_factory=producer_factory,
            )
        )
        state = (
            None
            if args.state_topic is None
            else KafkaSnapshotStore(
                args.bootstrap,
                args.state_topic,
                args.group,
                # it reads and writes, so what either client needs to connect
                config={
                    **shared,
                    **connection_options(consumer_config),
                    **connection_options(producer_config),
                },
                beat=watchdog.beat,
                consumer_factory=consumer_factory,
                producer_factory=producer_factory,
                max_snapshot_bytes=args.max_snapshot_bytes,
            )
        )
        marker_writer = (
            None
            if args.event_time
            else KafkaMarkerWriter(
                args.bootstrap, producer_config, producer_factory=producer_factory
            )
        )
        route_table = None
        follower = None
        if args.routed_events is not None:
            from patternstudio.runtime.router import RouteFollower, RouteTable

            route_table = RouteTable(args.routed_events, public_keys)
            if consumer_factory is None:  # with fakes: no routes
                follower = RouteFollower(
                    args.bootstrap,
                    args.routed_events,
                    route_table,
                    config=connection_options(rules_config),
                )
    except KafkaUnavailableError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_NO_KAFKA
    except ValueError as exc:  # invalid client configuration
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_USAGE
    except Exception as exc:  # the client library refused an option
        why = refused_config(exc, rules_config, producer_config, shared)
        if why is None:
            raise
        print(f"error: {why}", file=sys.stderr)
        return EXIT_USAGE
    store: SnapshotStore = FileSnapshotStore(args.state_dir) if state is None else state
    look = None
    committed = None
    events_committed = True
    idle = None
    if consumer_factory is None:
        # as the rules consumer: what it needs to connect, the brokers need too
        ask = ask_broker(rules_config, args.rules_topic, PROBE_TIMEOUT_S)
        look = KafkaProbe(args.bootstrap, ask).look
        # the last stable offsets: the ends for the rule feed, and for the consumer of the events
        # if it reads read_committed (the default); an open transaction is no missing progress
        stable = ask_broker(rules_config, args.rules_topic, PROBE_TIMEOUT_S, committed=True)
        committed = KafkaProbe(args.bootstrap, stable).look
        events_committed = (
            consumer_config.get("isolation.level", "read_committed") == "read_committed"
        )
        topics = list(config.events_topics)
        group = ask_group(args.bootstrap, consumer_config, args.group, topics, PROBE_TIMEOUT_S)
        idle = IdleMember("events consumer", topics, args.group, group, partial=True)
    monitor = Monitor(
        feed, look, stuck, idle=idle, committed=committed, events_committed=events_committed
    )
    if look is not None:
        feed.check_with(monitor.hurry)
    source: Any = None
    server: MetricsServer | None = None
    # what the endpoint serves: swapped (atomic reference) once the worker exists
    endpoint: dict[str, Callable[[], Any]] = {
        "text": lambda: STARTING_TEXT,
        "health": lambda: "starting",
        "warnings": list,
    }
    code = EXIT_OK
    watchdog.start()
    monitor.start()
    certificates.start()  # a warning now and once a day if one ends soon
    try:
        if group_members is None and consumer_factory is None:
            group_members = tier_guard.describe_group(args.bootstrap, consumer_config)
        if group_members is not None:
            watchdog.beat()
            foreign = tier_guard.ask_foreign(
                group_members, args.group, tier_guard.own_prefix(tier_guard.WORKER)
            )
            watchdog.beat()
            if foreign:
                what = (
                    "This worker does not join it: all workers of a group run one major version. "
                    "Stop the older ones before the workers of this version start"
                )
                print(f"error: {tier_guard.refusal(args.group, foreign, what)}", file=sys.stderr)
                code = EXIT_FAILURE
                return code
        if args.metrics_port is not None:
            server = MetricsServer(
                # the files are read at each scrape: a renewed certificate shows without a restart
                lambda: endpoint["text"]() + certificate_text(certificates),
                args.metrics_host,
                args.metrics_port,
                health=lambda: endpoint["health"](),
                warnings=lambda: endpoint["warnings"](),
                token=metrics_token,
                tls=metrics_tls,
            )
            server.start()
            logger.info(
                "metrics on %s://%s:%d/metrics%s",
                "http" if metrics_tls is None else "https",
                args.metrics_host,
                server.port,
                "" if metrics_token is None else ", with a token",
            )
            if metrics_token is None and not is_loopback(args.metrics_host):
                logger.warning(
                    "--metrics-insecure: the metrics on %s have no authentication",
                    args.metrics_host,
                )
        prefetched: list[RuleUpdate] = []
        deadline = (
            None
            if args.rules_catchup_timeout_s <= 0
            else monotonic() + args.rules_catchup_timeout_s
        )
        while True:
            if stop():
                return EXIT_OK
            watchdog.beat()
            prefetched.extend(feed.poll())
            watchdog.beat()
            kafka_sink.serve()
            if feed.caught_up() and (state is None or state.ready()):
                break
            if deadline is not None and monotonic() >= deadline:
                logger.error(
                    "rule feed (topic %r) or state topic not ready after %.0f s: giving up",
                    args.rules_topic,
                    args.rules_catchup_timeout_s,
                )
                return EXIT_RULES_TIMEOUT
            sleep(0.05)
        routed = None
        if route_table is not None:
            if follower is not None:
                follower.start()
                while not follower.wait_loaded(0.5):  # /healthz names the problem meanwhile
                    watchdog.beat()
                    if stop():
                        return EXIT_OK
            routed = RoutedTopics(route_table)
            routed.refresh()
            logger.info(
                "routed rules run on the routed topics of %r: %s",
                args.routed_events,
                ", ".join(sorted(routed.topics)) or "none yet",
            )
        logger.info(
            "rule feed caught up (%d updates); joining group %r", len(prefetched), args.group
        )
        if read_config is None and consumer_factory is None:
            read_config = _config_reader(args.bootstrap, consumer_config, CONFIG_TIMEOUT_S)
        if marker_writer is not None and read_config is not None:
            for topic in config.events_topics:
                check_events_topic(
                    topic,
                    read_config,
                    marker_writer,
                    producer_config.get("sasl.username", ""),
                    stop=stop,
                    beat=watchdog.beat,
                    sleep=sleep,
                )
                if stop():
                    return EXIT_OK
        if describe is None and consumer_factory is None:
            describe = ask_cluster(args.bootstrap, consumer_config, CONFIG_TIMEOUT_S)
        not_durable = None
        if describe is not None:
            used = (args.rules_topic, args.alerts_topic, dead_letter_topic, args.state_topic)
            not_durable = check_durability(
                [*config.events_topics, *(topic for topic in used if topic is not None)],
                describe,
                stop=stop,
                beat=watchdog.beat,
                sleep=sleep,
            )
            if stop():
                return EXIT_OK
        try:
            own = config.events_topics
            routed_topics = () if routed is None else sorted(routed.topics - set(own))
            source = KafkaSource(
                args.bootstrap,
                args.group,
                [*own, *routed_topics],
                config=consumer_config,
                consumer_factory=consumer_factory,
            )
        except Exception as exc:
            why = refused_config(exc, consumer_config)
            if why is None:
                raise
            print(f"error: {why}", file=sys.stderr)
            code = EXIT_USAGE
            return code
        if state is not None:
            state.attach(source)
        worker = Worker(
            source,
            _PrefetchedFeed(feed, prefetched),
            DedupSink(kafka_sink),
            store,
            clock,
            config,
            dead_letter,
            beat=watchdog.beat,
            marker_writer=marker_writer,
            routed=routed,
        )
        worker.topics_not_durable = not_durable
        monitor.worker = worker
        if server is not None:
            worker.publish_metrics()
            endpoint["text"] = lambda: worker.metrics_text
            endpoint["health"] = lambda: (
                monitor.why() or (None if follower is None else follower.problem()) or "ok"
            )
            endpoint["warnings"] = worker.warnings
        worker.run(stop, idle_sleep=idle_sleep)  # checkpoints every partition at the end
    except FatalSinkError:
        logger.exception(
            "the alerts producer failed fatally: stopping without checkpoint (restart the "
            "process; partitions replay from their last snapshot)"
        )
        code = EXIT_SINK_FATAL
    except Exception:
        logger.exception("worker failed")
        code = EXIT_FAILURE
    finally:
        certificates.stop()
        monitor.stop()
        monitor.worker = None
        if code != EXIT_OK and source is not None:
            # no checkpoint of possibly inconsistent state in the revoke of close()
            source.on_rebalance(lambda tps: None, lambda tps: None)
        if server is not None:
            server.stop()
        for close in (
            getattr(source, "close", None),
            kafka_sink.close,
            getattr(dead_letter, "close", None),
            getattr(marker_writer, "close", None),
            feed.close,
            getattr(state, "close", None),
            getattr(follower, "stop", None),
        ):
            if close is None:
                continue
            watchdog.beat()
            try:
                close()
            except Exception:
                logger.warning("close failed", exc_info=True)
                code = code or EXIT_FAILURE
        watchdog.stop()
    return code


def run_router(
    args: argparse.Namespace,
    *,
    router_factory: Callable[..., Any] | None = None,
    end_process: Callable[[int], object] = os._exit,
) -> int:
    """Run the ``route`` command until SIGINT or SIGTERM; returns the exit code (module doc).
    ``router_factory`` replaces :class:`~patternstudio.runtime.router.Router` in tests."""
    try:
        client_config = {
            **connection_config(args.kafka_config_file),
            "bootstrap.servers": args.bootstrap,
        }
        metrics_token, metrics_tls = metrics_access(args)
        public_keys = rules_public_keys(args.rules_public_key)
        consumer_config = parse_key_values(args.consumer_config, "--consumer-config")
    except ImportError:
        print("error: --rules-public-key needs pip install patternstudio[kafka]", file=sys.stderr)
        return EXIT_NO_KAFKA
    except (ValueError, TypeError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_USAGE
    from patternstudio.runtime.kafka import KafkaDeadLetter, KafkaUnavailableError
    from patternstudio.runtime.metrics import Metrics
    from patternstudio.runtime.router import Router, RouterError

    limit_s = args.watchdog_s or None
    watchdog = Watchdog(limit_s, end=end_process, tick_s=min(1.0, (limit_s or 1.0) / 10))
    make = Router if router_factory is None else router_factory
    logger.info("connecting to Kafka at %s as %s", args.bootstrap, principal(client_config))
    dead_letter: Any = None
    try:
        if args.dead_letter_topic is not None:
            dead_letter = KafkaDeadLetter(
                args.bootstrap, args.dead_letter_topic, config=client_config
            )
        router = make(
            client_config,
            args.config_topic,
            args.group,
            instance=args.instance_id,
            public_keys=public_keys,
            dead_letter=dead_letter,
            beat=watchdog.beat,
            transaction_timeout_ms=args.transaction_timeout_ms,
            consumer_config=consumer_config,
            progress_margin_ms=args.progress_margin_ms,
        )
    except Exception as exc:
        if dead_letter is not None:  # its producer has threads of its own
            try:
                dead_letter.close()
            except Exception:
                logger.warning("close failed", exc_info=True)
        if isinstance(exc, KafkaUnavailableError):
            print(f"error: {exc}", file=sys.stderr)
            return EXIT_NO_KAFKA
        why = str(exc) if isinstance(exc, ValueError) else refused_config(exc, client_config)
        if why is None:  # not an option that the client library refused
            raise
        print(f"error: {why}", file=sys.stderr)
        return EXIT_USAGE

    def _on_signal(signum: int, frame: object) -> None:
        logger.info("signal %d: stopping after the current transaction", signum)
        router.stop(0)

    handlers: dict[int, Any] = {}
    if threading.current_thread() is threading.main_thread():
        for name in ("SIGINT", "SIGTERM", "SIGBREAK"):  # SIGBREAK: Ctrl+Break on Windows
            sig = getattr(signal, name, None)
            if sig is not None:
                handlers[sig] = signal.signal(sig, _on_signal)
    server: MetricsServer | None = None
    code = EXIT_OK
    watchdog.start()
    try:
        if args.metrics_port is not None:
            server = MetricsServer(
                lambda: Metrics.from_router(router).render_prometheus(),
                args.metrics_host,
                args.metrics_port,
                health=router.health,
                warnings=router.warnings,
                token=metrics_token,
                tls=metrics_tls,
            )
            server.start()
            logger.info("metrics on port %d", server.port)
        router.run()
    except RouterError as exc:
        logger.error("router failed: %s", exc)
        code = EXIT_FAILURE
    except Exception:
        logger.exception("router failed")
        code = EXIT_FAILURE
    finally:
        if server is not None:
            server.stop()
        if dead_letter is not None:
            try:
                dead_letter.close()
            except Exception:
                logger.warning("close failed", exc_info=True)
        watchdog.stop()
        for sig, handler in handlers.items():
            signal.signal(sig, handler)
    return code


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)  # exits with 2 on invalid arguments
    logging.basicConfig(
        level=getattr(logging, str(args.log_level).upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    tier_guard.use(tier_guard.WORKER)  # the client id of every Kafka client of this process (R36)
    if args.command == "delete-state":
        return delete_state(args)
    if args.command == "route":
        return run_router(args)
    stopping = threading.Event()

    def _on_signal(signum: int, frame: object) -> None:
        logger.info("signal %d: stopping after the current step", signum)
        stopping.set()

    for name in ("SIGINT", "SIGTERM", "SIGBREAK"):  # SIGBREAK: Ctrl+Break on Windows
        sig = getattr(signal, name, None)
        if sig is not None:
            signal.signal(sig, _on_signal)
    return run(args, stopping.is_set)


if __name__ == "__main__":
    sys.exit(main())

"""Command line of the API: ``python -m patternstudio.api serve ...``.

Examples::

    python -m patternstudio.api serve --embedded --db rules.db
    python -m patternstudio.api serve --bootstrap kafka:9092 --db rules.db
    python -m patternstudio.api serve --bootstrap k1:9092,k2:9092,k3:9092 \\
        --config-topic patternstudio.config --webhooks-topic patternstudio.webhooks

``--embedded`` matches events inside the API process. Without it ``--bootstrap`` is required:
rules and events go to Kafka and workers (``python -m patternstudio.runtime worker``) match them;
see :mod:`patternstudio.api.kafka_backend`. ``--events-topic TOPIC=STREAM`` names the stream the
workers give to the events topic (``default`` when omitted). ``--shared-events-topic
TOPIC[=DEFAULT_STREAM]`` takes its place if the topic holds many streams, for workers with
``--shared-events``. Everything else is configured by the
``PATTERNSTUDIO_API_*`` variables (:meth:`patternstudio.api.settings.Settings.from_env`), the
tokens too (``PATTERNSTUDIO_API_TOKENS``): a flag would show them in the process list. The options
to connect to Kafka (TLS, SASL) come from ``PATTERNSTUDIO_KAFKA_*`` variables or
``--kafka-config-file`` (:mod:`patternstudio.runtime.kafka_config`). ``--db``
wins over ``PATTERNSTUDIO_API_DB``; without either, nothing persists. With ``--dead-letter-topic``
(that of the workers) ``GET /v2/rules/{id}`` shows the overflows of each rule (R26).

Run one process per database file. With ``--config-topic`` instead of a database, rules, streams and
webhooks are in that Kafka topic, and any number of processes with the same topics and
``PATTERNSTUDIO_API_EVENT_KEY_FIELDS`` serve them (:mod:`patternstudio.api.replica`). They share the
delivery of the webhooks through ``--webhooks-topic`` (:mod:`patternstudio.api.webhook_delivery`). A
process with other settings ends with code 1. On SIGINT or SIGTERM the server ends the alert streams
and waits for open requests for the dry-run timeout plus 5 s (15 s by default), then stops the
backend and the webhooks: give a container a longer grace period (45 s). At most
``PATTERNSTUDIO_API_MAX_CONNECTIONS`` (256) connections are served at once, alert streams included;
others get 503. A connection that is silent or sends its request too slowly is closed.

**No plain HTTP beyond loopback.** ``--host`` (127.0.0.1) other than a loopback address, ``0.0.0.0``
and ``::`` included, needs ``--tls-cert FILE --tls-key FILE`` or ``--tls-self-signed``; else the
start ends with code 2. ``--insecure-http`` serves plain HTTP there all the same, for a proxy in
front that ends TLS. ``--tls-self-signed`` keeps an ECDSA P-256 key and a certificate for 365 days
in ``--tls-dir DIR`` (default: the directory of ``--db``): made at the first start, reused, made
again at a start when 30 days or fewer are left; ``--tls-name NAME`` (repeatable; default: the host
name and ``localhost``) names it. Each start prints the file and its SHA-256 fingerprint
(:mod:`patternstudio.api.tls`).

**TLS.** ``--tls-cert FILE --tls-key FILE`` serve HTTPS only, TLS 1.2 at least: the certificate,
with the chain up to the CA after it, and its key, in PEM form, the key without a password. A file
that cannot be read, or a key that does not match, ends the start with code 1 and a message that
names the file (:func:`patternstudio.api.server.tls_context`). The files are read once, at the
start: a renewed certificate is served after a restart. Its days left are in
``certificate_days_left`` too. The handshake has the time of a request head
(``PATTERNSTUDIO_API_REQUEST_HEAD_TIMEOUT_S``).

With Kafka, a thread asks once at the start whether the topics survive a lost broker
(:func:`patternstudio.runtime.topic_checks.check_durability`): a warning and the metric
``topics_not_durable`` tell if not. The server does not wait for it. The certificate files of the
connection (``ssl.ca.location``, ``ssl.certificate.location``) are in the metric
``certificate_days_left``, read at each scrape; below 30 days the log warns at the start and once a
day (:mod:`patternstudio.runtime.certificates`).

**Logs.** uvicorn logs an unhandled error with its traceback, and an exception message can quote
the request. Every line therefore goes through :class:`SafeFormatter`, which writes the type of
the error only. uvicorn's access log is off, because it would show query strings; the API's own
access log (logger ``patternstudio.api.access``, one JSON object per line, no prefix) has none.

**Event time** (one server, R27). ``serve --embedded --event-time`` runs the event-time watermark of
a worker with ``--event-time``, with the same options and defaults: ``--max-out-of-orderness-ms``
(0), ``--idle-timeout-ms`` (none; unsafe for backfills) and ``--lateness-ms``, a deprecated alias of
the first. The variables ``PATTERNSTUDIO_API_EVENT_TIME``, ``_MAX_OUT_OF_ORDERNESS_MS``,
``_IDLE_TIMEOUT_MS`` and ``_LATENESS_MS`` do the same; a flag wins over its variable. A bound or an
idle timeout without event time, or event time with ``--bootstrap``, ends the start with code 2
(:mod:`patternstudio.api.embedded`, Event time). Processing time stays the default.

**Import and export.** ``serve --config-topic ... --import-db FILE`` imports the rules, versions and
streams of a SQLite database of 2.x at the start, once (:mod:`patternstudio.api.config_transfer`);
the file is only read. Live rules of the rules topic that the file does not hold refuse the import,
unless ``--import-allow-removals`` takes them away. ``export-db --bootstrap ... --config-topic TOPIC
FILE`` writes the config topic into a new database, never over an existing file. Its rules are in
format 3; a rule that this release refuses is copied as it is stored, and the log lists it::

    python -m patternstudio.api export-db --bootstrap k1:9092 --config-topic patternstudio.config \\
        backup.db

**One server.** With ``--db FILE`` the database keeps the rules, the streams and the webhooks, and
with ``--embedded`` also the newest alerts (``PATTERNSTUDIO_API_ALERT_LOG_MAX``, 10 000) and how far
each webhook was delivered (:mod:`patternstudio.api.sqlite_alert_log`). A file of 2.x is copied to
``FILE.2.1-backup`` (``FILE.2.0-backup`` for schema 1) and then moved to schema 3. The secrets of
the webhooks are encrypted with ``PATTERNSTUDIO_API_SECRET_KEY_FILE``, or else with ``FILE.key``,
which the first start makes (mode 600) and names in the log. Without ``--db`` nothing persists,
and the start log says so.

**Secrets at rest.** ``--config-topic`` needs ``PATTERNSTUDIO_API_SECRET_KEY_FILE`` (else exit code
2): the webhooks are kept encrypted with that key (:mod:`patternstudio.api.secret_box`). During a
rotation ``--previous-secret-key-file FILE`` (or ``PATTERNSTUDIO_API_PREVIOUS_SECRET_KEY_FILE``)
gives the key before it. ``rotate-secret-key --bootstrap ... --config-topic TOPIC --new FILE``
encrypts every secret of the config topic again with the key in ``FILE``, in one transaction; it
takes the old key from those two variables::

    python -m patternstudio.api rotate-secret-key --bootstrap k1:9092 \\
        --config-topic patternstudio.config --new new.key

``rotate-secret-key --db FILE --new NEW`` does the same for the database of one server, which
must be stopped; the old key is ``FILE.key`` or in those variables. Then start the server with
``NEW`` in ``PATTERNSTUDIO_API_SECRET_KEY_FILE``.

**Signed rules.** With ``PATTERNSTUDIO_API_RULES_SIGNING_KEY_FILE`` (an Ed25519 private key in PEM)
every record of the rules topic is signed (:mod:`patternstudio.runtime.rule_signing`), and at the
start the rules whose records are signed with the key before it
(``PATTERNSTUDIO_API_RULES_PREVIOUS_PUBLIC_KEY_FILE``) are written again, signed
(:mod:`patternstudio.api.config_repair`); a file that holds no such key is exit code 2. Without
it the log warns at the start that the records are not signed.
``PATTERNSTUDIO_API_RULES_SIGN_UNSIGNED=once``, for one start in step 3 of the upgrade from 2.1,
signs the unsigned rules of the config topic while no record is signed yet.

**Before an upgrade.** ``upgrade-check FILE [--json]`` reads a SQLite file of 2.x (a database, or
what ``export-db`` wrote) or the records of a config topic, one JSON object ``{"key", "value"}``
per line, and lists what 3.0 does otherwise, with the fix of each
(:mod:`patternstudio.api.upgrade_check`). It never changes the file. Exit code ``0`` when nothing
is listed, ``1`` when something is, ``2`` when the file cannot be read.

**One major version in each tier** (R36). Every Kafka client of the API says
``patternstudio-api/<version>`` as its client id (:mod:`patternstudio.runtime.tier_guard`). An
instance that finds a config topic of format 1 does not move it to format 2 while the webhooks group
or the group ``patternstudio-worker`` has members of another major version (2.1 shows
``rdkafka``): the start ends with code 1 and names them. When the brokers do not say (no
``Describe`` on the group), the log warns and the start goes on.

Exit codes: ``0`` clean stop, ``1`` failure (port in use, unusable database, failed startup; see
the log), ``2`` invalid arguments or environment, ``3`` the ``api`` or ``kafka`` extra is missing.
"""

from __future__ import annotations

import argparse
import logging
import math
import os
import re
import signal
import sys
import threading
from collections.abc import Sequence
from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING, Any

# Keep this module light, and free of fastapi and uvicorn: a dry-run child process is spawned and
# imports it again.
from patternstudio.api.settings import Settings
from patternstudio.api.streams import STREAM_NAME_RE

if TYPE_CHECKING:
    import ssl

    from fastapi import FastAPI

    from patternstudio.api.backend import Backend
    from patternstudio.api.incidents import IncidentReader
    from patternstudio.api.metrics import Metrics
    from patternstudio.api.replica import Replica
    from patternstudio.api.secret_box import SecretBox
    from patternstudio.api.server import ApiServer
    from patternstudio.api.webhook_delivery import WebhookDelivery
    from patternstudio.runtime.certificates import CertificateWatch
    from patternstudio.runtime.rule_signing import RuleSigner

log = logging.getLogger("patternstudio.api")

EXIT_OK = 0
EXIT_FAILURE = 1
EXIT_USAGE = 2
EXIT_NO_EXTRA = 3
DEFAULT_STREAM = "default"
TOPIC_RE = re.compile(r"[A-Za-z0-9._-]{1,249}")  # what Kafka allows
TRACEBACK = "Traceback (most recent call last)"


class SafeFormatter(logging.Formatter):
    """One line per record; of an exception only its type, never message or traceback.

    Starlette hands uvicorn a failed lifespan as a formatted traceback, which is then the log
    *message*: such a message is dropped whole. The app's lifespan logs the error type itself.
    """

    def __init__(self, fmt: str = "%(asctime)s %(levelname)s %(name)s: %(message)s") -> None:
        super().__init__(fmt)

    def format(self, record: logging.LogRecord) -> str:
        error = record.exc_info[0] if record.exc_info else None
        clean = logging.makeLogRecord(record.__dict__)
        if TRACEBACK in clean.getMessage():
            clean.msg, clean.args = "an error was logged (traceback omitted)", None
        clean.exc_info = clean.exc_text = clean.stack_info = None
        line = " ".join(super().format(clean).split("\n")).rstrip()
        return line if error is None else f"{line} [{error.__name__}]"


def _configure_logging() -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(SafeFormatter())
    logging.basicConfig(level=logging.INFO, handlers=[handler], force=True)
    # the access log is JSON lines for log shippers: no timestamp/level prefix, same leak guard
    access = logging.StreamHandler()
    access.setFormatter(SafeFormatter("%(message)s"))
    access_log = logging.getLogger("patternstudio.api.access")
    access_log.handlers[:] = [access]
    access_log.propagate = False  # no second, prefixed copy through the root handler
    # uncaught errors of threads would otherwise be printed with their traceback
    threading.excepthook = lambda args: log.error("a thread died: %s", args.exc_type.__name__)


def _port(text: str) -> int:
    value = int(text)
    if not 0 <= value <= 65535:
        raise argparse.ArgumentTypeError(f"must be between 0 and 65535, got {value}")
    return value


def _bootstrap(text: str) -> str:
    if not text.strip():
        raise argparse.ArgumentTypeError("must not be empty")
    return text.strip()


def _non_negative(text: str) -> int:
    value = int(text)
    if value < 0:
        raise argparse.ArgumentTypeError(f"must be >= 0, got {value}")
    return value


def _positive(text: str) -> int:
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError(f"must be >= 1, got {value}")
    return value


def _topic(text: str) -> str:
    if TOPIC_RE.fullmatch(text) is None:
        raise argparse.ArgumentTypeError(f"a topic must match {TOPIC_RE.pattern}, got {text!r}")
    return text


def _topic_and_stream(text: str) -> tuple[str, str]:
    topic, sep, stream = (part.strip() for part in text.partition("="))
    if not topic or (sep and not stream):
        raise argparse.ArgumentTypeError(f"expected TOPIC or TOPIC=STREAM, got {text!r}")
    if sep and STREAM_NAME_RE.fullmatch(stream) is None:
        raise argparse.ArgumentTypeError(
            f"a stream must match {STREAM_NAME_RE.pattern}, got {stream!r}"
        )
    return _topic(topic), stream or DEFAULT_STREAM


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m patternstudio.api")
    sub = parser.add_subparsers(dest="command", required=True)
    s = sub.add_parser("serve", help="serve the /v2 API")
    s.add_argument("--host", default="127.0.0.1")
    s.add_argument("--port", type=_port, default=8000)
    s.add_argument("--db", help="SQLite file of the rules (default: PATTERNSTUDIO_API_DB)")
    where = s.add_mutually_exclusive_group(required=True)
    where.add_argument("--embedded", action="store_true", help="match in this process, no Kafka")
    where.add_argument(
        "--bootstrap", type=_bootstrap, help="Kafka bootstrap servers HOST:PORT[,...]"
    )
    events = s.add_mutually_exclusive_group()
    events.add_argument(
        "--events-topic",
        type=_topic_and_stream,
        default=("patternstudio.events", DEFAULT_STREAM),
        metavar="TOPIC[=STREAM]",
        help="the topic holds the events of one stream (default: patternstudio.events=default)",
    )
    events.add_argument(
        "--shared-events-topic",
        type=_topic_and_stream,
        metavar="TOPIC[=DEFAULT_STREAM]",
        help="the topic holds the events of many streams, which one rule can join. Every worker "
        "must already run with --shared-events for it",
    )
    s.add_argument("--rules-topic", type=_topic, default="patternstudio.rules")
    s.add_argument("--alerts-topic", type=_topic, default="patternstudio.alerts")
    s.add_argument(
        "--dead-letter-topic",
        type=_topic,
        metavar="TOPIC",
        help="the --dead-letter-topic of the workers: the overflows of each rule in it are shown "
        "by GET /v2/rules/{id} (needs --bootstrap and Read on the topic)",
    )
    s.add_argument(
        "--config-topic",
        type=_topic,
        metavar="TOPIC",
        help="compacted topic with one partition that holds rules, streams and webhooks, for "
        "several instances; needs --bootstrap and takes the place of --db",
    )
    s.add_argument(
        "--webhooks-topic",
        type=_topic,
        default="patternstudio.webhooks",
        metavar="TOPIC",
        help="with --config-topic: compacted topic that divides the webhooks among the instances "
        "and holds how far each was delivered (default: patternstudio.webhooks)",
    )
    s.add_argument(
        "--kafka-config-file",
        metavar="FILE",
        help="key=value lines with the options to connect to Kafka (TLS, SASL); also from "
        "PATTERNSTUDIO_KAFKA_* variables, e.g. PATTERNSTUDIO_KAFKA_SASL_PASSWORD",
    )
    s.add_argument(
        "--import-db",
        type=Path,
        metavar="FILE",
        help="with --config-topic: import the rules and streams of this SQLite database of 2.0 at "
        "the start, once; the file is only read. Once imported, the file is not needed",
    )
    s.add_argument(
        "--import-allow-removals",
        action="store_true",
        help="with --import-db: take away the live rules of the rules topic that the file does not "
        "hold, instead of refusing the import",
    )
    s.add_argument(
        "--previous-secret-key-file",
        type=Path,
        metavar="FILE",
        help="with --config-topic, during a rotation of the secret key: the key before the one in "
        "PATTERNSTUDIO_API_SECRET_KEY_FILE (default: PATTERNSTUDIO_API_PREVIOUS_SECRET_KEY_FILE)",
    )
    s.add_argument(
        "--tls-cert",
        type=Path,
        metavar="FILE",
        help="serve HTTPS with this certificate, in PEM form, followed by the chain up to the CA; "
        "needs --tls-key",
    )
    s.add_argument(
        "--tls-key",
        type=Path,
        metavar="FILE",
        help="the private key of --tls-cert, in PEM form and without a password; mode 600",
    )
    s.add_argument(
        "--tls-self-signed",
        action="store_true",
        help="serve HTTPS with a self-signed certificate, made at the first start and renewed 30 "
        "days before it ends; each start prints its SHA-256 fingerprint",
    )
    s.add_argument(
        "--tls-dir",
        type=Path,
        metavar="DIR",
        help="with --tls-self-signed: where its certificate and key are kept (default: the "
        "directory of --db)",
    )
    s.add_argument(
        "--tls-name",
        action="append",
        metavar="NAME",
        help="with --tls-self-signed: a host name or address of the certificate; repeatable "
        "(default: the name of this machine and localhost)",
    )
    s.add_argument(
        "--event-time",
        action="store_true",
        help="with --embedded: event-time watermark, as a worker with --event-time (default: "
        "PATTERNSTUDIO_API_EVENT_TIME; otherwise processing time)",
    )
    s.add_argument(
        "--max-out-of-orderness-ms",
        type=_non_negative,
        default=None,
        help="event-time watermark bound: the watermark trails the greatest event timestamp "
        "seen by this much (not the per-rule allowed_lateness_ms); default 0",
    )
    s.add_argument(
        "--lateness-ms",
        type=_non_negative,
        default=None,
        help="DEPRECATED alias of --max-out-of-orderness-ms",
    )
    s.add_argument(
        "--idle-timeout-ms",
        type=_positive,
        default=None,
        help="event-time idle rule: with no event for this long, the watermark follows the clock; "
        "unsafe for backfills",
    )
    s.add_argument(
        "--max-state-bytes",
        type=_positive,
        default=None,
        help="with --embedded: most bytes that the engine state may take, by its estimate; past it "
        "the keys updated longest ago are shed (default: PATTERNSTUDIO_API_MAX_STATE_BYTES, else "
        "60%% of the memory limit of the container, none without one)",
    )
    s.add_argument(
        "--insecure-http",
        action="store_true",
        help="serve plain HTTP on an address that is not loopback, such as 0.0.0.0: only behind a "
        "proxy that ends TLS. Anyone on the way can read the tokens",
    )
    u = sub.add_parser(
        "upgrade-check",
        help="list what 3.0 does otherwise with a database, an export or config records of 2.x; "
        "changes nothing",
    )
    u.add_argument(
        "file",
        type=Path,
        metavar="FILE",
        help="a SQLite file (database or export-db), or config records as JSON lines",
    )
    u.add_argument("--json", action="store_true", help="one JSON object with every section")
    e = sub.add_parser("export-db", help="write the config topic into a new SQLite database")
    e.add_argument("--bootstrap", type=_bootstrap, required=True, help="HOST:PORT[,...]")
    e.add_argument("--config-topic", type=_topic, required=True, metavar="TOPIC")
    e.add_argument(
        "--kafka-config-file",
        metavar="FILE",
        help="key=value lines with the options to connect to Kafka (TLS, SASL)",
    )
    e.add_argument("file", type=Path, metavar="FILE", help="a file that does not exist yet")
    r = sub.add_parser(
        "rotate-secret-key",
        help="encrypt the secrets of the config topic, or of the database, again with a new key, "
        "in one transaction",
    )
    r.add_argument("--bootstrap", type=_bootstrap, help="HOST:PORT[,...]")
    r.add_argument("--config-topic", type=_topic, metavar="TOPIC")
    r.add_argument(
        "--db",
        metavar="FILE",
        help="the SQLite file of one server, in place of --bootstrap and --config-topic; stop the "
        "server first",
    )
    r.add_argument(
        "--kafka-config-file",
        metavar="FILE",
        help="key=value lines with the options to connect to Kafka (TLS, SASL)",
    )
    r.add_argument(
        "--new",
        type=Path,
        required=True,
        metavar="FILE",
        help="the new key file; the old key is in PATTERNSTUDIO_API_SECRET_KEY_FILE or "
        "PATTERNSTUDIO_API_PREVIOUS_SECRET_KEY_FILE, or with --db in <FILE>.key",
    )
    return parser


def with_event_time(args: argparse.Namespace, settings: Settings) -> Settings:
    """``settings`` with the event-time options of ``serve``, which win over the variables
    (``ValueError`` if they do not fit: as for a worker, and with ``--embedded`` only)."""
    bound = args.max_out_of_orderness_ms
    if args.lateness_ms is not None:
        log.warning("--lateness-ms is deprecated: use --max-out-of-orderness-ms")
        if bound is not None and bound != args.lateness_ms:
            raise ValueError("--lateness-ms and --max-out-of-orderness-ms disagree")
        bound = args.lateness_ms
    changes: dict[str, Any] = {}
    if args.event_time:
        changes["event_time"] = True
    if bound is not None:
        changes["max_out_of_orderness_ms"] = bound
    if args.idle_timeout_ms is not None:
        changes["idle_timeout_ms"] = args.idle_timeout_ms
    settings = replace(settings, **changes)
    if settings.event_time and not args.embedded:
        raise ValueError(
            "event time (--event-time, PATTERNSTUDIO_API_EVENT_TIME) is for --embedded: with Kafka "
            "the workers match, start them with --event-time"
        )
    return settings


def rotate_problem(args: argparse.Namespace, settings: Settings) -> str | None:
    """Why the arguments of ``rotate-secret-key`` do not fit together."""
    if args.db is not None:
        if args.bootstrap is not None or args.config_topic is not None:
            return "--db excludes --bootstrap and --config-topic: the secrets are in one place"
        return None
    if args.bootstrap is None or args.config_topic is None:
        return "rotate-secret-key needs --bootstrap and --config-topic, or --db FILE"
    if not settings.secret_key_file and not settings.previous_secret_key_file:
        return f"rotate-secret-key needs the old key in {KEY_VARIABLE}"
    return None


def tls_problem(args: argparse.Namespace, settings: Settings) -> str | None:
    """Why the TLS options do not fit together or with ``--host``; fills in ``args.tls_dir``."""
    from patternstudio.api.tls import certificate_name, is_loopback

    if (args.tls_cert is None) != (args.tls_key is None):
        return "--tls-cert and --tls-key go together"
    given = args.tls_cert is not None
    if [args.tls_self_signed, given, args.insecure_http].count(True) > 1:
        return (
            "give one of --tls-cert FILE --tls-key FILE, --tls-self-signed and --insecure-http: "
            "they exclude each other"
        )
    for option, value in (("--tls-dir", args.tls_dir), ("--tls-name", args.tls_name)):
        if value is not None and not args.tls_self_signed:
            return f"{option} needs --tls-self-signed"
    for name in args.tls_name or ():
        try:
            certificate_name(name)
        except ValueError as exc:
            return f"--tls-name: {exc}"
    if args.tls_self_signed and args.tls_dir is None:
        if settings.db_path in ("", ":memory:"):
            return (
                "--tls-self-signed needs --tls-dir DIR, or --db: the certificate is kept next "
                "to the database"
            )
        args.tls_dir = Path(settings.db_path).parent
    if settings.auth_disabled and not is_loopback(args.host):
        return (
            f"--host {args.host} is not a loopback address, and PATTERNSTUDIO_API_AUTH_DISABLED "
            "opens every route without a token: serve on a loopback address, or give tokens"
        )
    if given or args.tls_self_signed or args.insecure_http or is_loopback(args.host):
        return None
    return (
        f"--host {args.host} is not a loopback address, and plain HTTP would carry the tokens "
        "unencrypted: serve HTTPS with --tls-cert FILE --tls-key FILE or --tls-self-signed, or "
        "give --insecure-http if a proxy in front of the API ends TLS"
    )


def graceful_timeout_s(settings: Settings) -> int:
    """How long a stopping server waits for open requests: longer than a dry-run or
    an ingestion may take."""
    return math.ceil(max(settings.dryrun_timeout_s, settings.ingest_timeout_s)) + 5


def events_source(args: argparse.Namespace) -> tuple[str, str, bool]:
    """The events topic, its (default) stream, and whether it holds others too."""
    topic, stream = args.shared_events_topic or args.events_topic
    return topic, stream, args.shared_events_topic is not None


def topic_problem(args: argparse.Namespace, settings: Settings) -> str | None:
    """Why ``--config-topic`` does not fit the other arguments."""
    if args.import_db is not None:
        if args.config_topic is None:
            return "--import-db needs --config-topic: it imports into the config topic"
    elif args.import_allow_removals:
        return "--import-allow-removals needs --import-db"
    if args.config_topic is None:
        return None
    if args.embedded:
        return "--config-topic needs --bootstrap"
    if args.db is not None:
        return "--config-topic and --db exclude each other: the state is in one place"
    if settings.db_path not in ("", ":memory:"):
        return (
            "--config-topic and PATTERNSTUDIO_API_DB exclude each other: the state is in one place"
        )
    events_topic, _, shared = events_source(args)
    events_option = "--shared-events-topic" if shared else "--events-topic"
    others = {
        events_option: events_topic,
        "--rules-topic": args.rules_topic,
        "--alerts-topic": args.alerts_topic,
        "--webhooks-topic": args.webhooks_topic,
    }
    same = [option for option, topic in others.items() if topic == args.config_topic]
    if same:
        return f"--config-topic and {same[0]} name the same topic"
    webhooks_topic = others.pop("--webhooks-topic")
    same = [option for option, topic in others.items() if topic == webhooks_topic]
    if same:
        return f"--webhooks-topic and {same[0]} name the same topic"
    if not settings.secret_key_file:
        return (
            f"--config-topic needs {KEY_VARIABLE}: a file with the secret key that encrypts the "
            "secrets of the webhooks, the same on every instance"
        )
    return None


def build_replica(
    args: argparse.Namespace, settings: Settings, signer: RuleSigner | None = None
) -> Replica | None:
    """What keeps the state in Kafka, or ``None`` without ``--config-topic``."""
    if args.config_topic is None:
        return None
    from patternstudio.api.replica import connect
    from patternstudio.runtime import tier_guard
    from patternstudio.runtime.kafka_config import connection_config

    topic, stream, shared = events_source(args)
    box = secret_box(settings)
    return connect(
        args.bootstrap,
        config_topic=args.config_topic,
        rules_topic=args.rules_topic,
        events_topic=topic,
        default_stream=stream,
        shared=shared,
        event_key_fields=settings.event_key_fields,
        max_versions=settings.max_rule_versions,
        timeout_s=settings.rule_lock_timeout_s,
        client_config=connection_config(args.kafka_config_file),
        import_from=args.import_db,
        import_allow_removals=args.import_allow_removals,
        box=box,
        signer=signer,
        tiers=tier_guard.api_tiers(),
    )


KEY_VARIABLE = "PATTERNSTUDIO_API_SECRET_KEY_FILE"
PREVIOUS_KEY_VARIABLE = "PATTERNSTUDIO_API_PREVIOUS_SECRET_KEY_FILE"


def read_key(path: str, what: str) -> bytes:
    """The key in the file ``path``. Raises ``ValueError`` with ``what`` and the path, never a
    byte of the file."""
    from patternstudio.api.secret_box import KeyFileError, load_key_file

    try:
        return load_key_file(Path(path))
    except KeyFileError as exc:
        raise ValueError(f"{what}: {exc}") from None
    except OSError as exc:
        raise ValueError(
            f"{what} {path} cannot be read: {exc.strerror or type(exc).__name__}"
        ) from None


def secret_box(settings: Settings) -> SecretBox:
    """The keys of the secrets at rest. Raises ``ValueError``."""
    from patternstudio.api.secret_box import SecretBox

    if not settings.secret_key_file:
        raise ValueError(f"--config-topic needs {KEY_VARIABLE}: the secret key of the webhooks")
    current = read_key(settings.secret_key_file, KEY_VARIABLE)
    previous = None
    if settings.previous_secret_key_file:
        what = f"{PREVIOUS_KEY_VARIABLE} (or --previous-secret-key-file)"
        previous = read_key(settings.previous_secret_key_file, what)
    return SecretBox(current, previous)


RULES_KEY_VARIABLE = "PATTERNSTUDIO_API_RULES_SIGNING_KEY_FILE"
RULES_PREVIOUS_VARIABLE = "PATTERNSTUDIO_API_RULES_PREVIOUS_PUBLIC_KEY_FILE"
RULES_SIGN_UNSIGNED_VARIABLE = "PATTERNSTUDIO_API_RULES_SIGN_UNSIGNED"


def rule_signer(settings: Settings) -> RuleSigner | None:
    """What signs the records of the rules topic (R19); ``None`` without a key file. Raises
    ``ValueError`` naming the file, never a byte of it."""
    if not settings.rules_signing_key_file:
        if settings.rules_previous_public_key_file:
            raise ValueError(f"{RULES_PREVIOUS_VARIABLE} needs {RULES_KEY_VARIABLE}")
        if settings.rules_sign_unsigned:
            raise ValueError(f"{RULES_SIGN_UNSIGNED_VARIABLE} needs {RULES_KEY_VARIABLE}")
        return None
    from patternstudio.runtime.rule_signing import (
        KeyFileError,
        RuleSigner,
        load_private_key,
        load_public_key,
    )

    path = Path(settings.rules_signing_key_file)
    try:
        private = load_private_key(path)
    except KeyFileError as exc:
        raise ValueError(f"{RULES_KEY_VARIABLE}: {exc}") from None
    trusted = []
    if settings.rules_previous_public_key_file:
        try:
            trusted.append(load_public_key(Path(settings.rules_previous_public_key_file)))
        except KeyFileError as exc:
            raise ValueError(f"{RULES_PREVIOUS_VARIABLE}: {exc}") from None
    signer = RuleSigner(private, trusted, sign_unsigned=settings.rules_sign_unsigned)
    if settings.rules_sign_unsigned:
        log.warning(
            "%s=once: this start signs the unsigned rules of the config topic if no record is "
            "signed yet (step 3 of the upgrade from 2.1). Remove the setting after this start",
            RULES_SIGN_UNSIGNED_VARIABLE,
        )
    try:
        mode = path.stat().st_mode
    except OSError:
        mode = 0
    if os.name != "nt" and mode & 0o077:
        log.warning(
            "%s %s can be read by other users than its owner (mode %o): chmod 600 it",
            *(RULES_KEY_VARIABLE, path, mode & 0o777),
        )
    return signer


def build_backend(
    args: argparse.Namespace,
    settings: Settings,
    replica: Replica | None = None,
    signer: RuleSigner | None = None,
) -> Backend | None:
    """The Kafka backend, or ``None`` for the embedded one that ``create_app`` makes."""
    if args.embedded:
        return None
    from patternstudio.api.kafka_backend import KafkaBackend
    from patternstudio.runtime.kafka_config import connection_config

    topic, stream, shared = events_source(args)
    return KafkaBackend(
        args.bootstrap,
        events_topic=topic,
        rules_topic=args.rules_topic,
        alerts_topic=args.alerts_topic,
        stream=stream,
        shared=shared,
        event_key_fields=settings.event_key_fields,
        alert_buffer=settings.alert_buffer,
        alert_buffer_bytes=settings.alert_buffer_bytes,
        ingest_timeout_s=settings.ingest_timeout_s,
        max_late_requests=max(1, settings.ingest_places // 2),
        max_ingest_bytes=settings.max_ingest_bytes,
        client_config=connection_config(args.kafka_config_file),
        rules_from=None if replica is None else replica.state,
        signer=signer,
        alert_dedup_window_ms=settings.alert_dedup_window_ms,
        max_routed_topics=settings.max_routed_topics,
    )


def build_incidents(args: argparse.Namespace) -> IncidentReader | None:
    """The reader of the incidents in ``--dead-letter-topic`` (P13), if one is named."""
    if args.dead_letter_topic is None:
        return None
    if args.embedded:
        raise ValueError("--dead-letter-topic needs --bootstrap: one server keeps its overflows")
    from patternstudio.api.incidents import IncidentReader
    from patternstudio.runtime.kafka_config import connection_config

    return IncidentReader(
        args.bootstrap,
        args.dead_letter_topic,
        client_config=connection_config(args.kafka_config_file),
    )


def build_delivery(
    args: argparse.Namespace, settings: Settings, replica: Replica | None, backend: Backend | None
) -> WebhookDelivery | None:
    """What delivers the webhooks of the config topic; ``None`` without ``--config-topic``."""
    if replica is None or backend is None:
        return None
    from patternstudio.api import webhook_delivery
    from patternstudio.api.alert_log import AlertLog
    from patternstudio.runtime.kafka_config import connection_config

    alerts = backend.alerts()
    if not isinstance(alerts, AlertLog):  # it is one if the backend takes the rules from Kafka
        return None
    return webhook_delivery.WebhookDelivery(
        args.bootstrap,
        args.webhooks_topic,
        alerts,
        replica.state,
        config_topic=args.config_topic,
        confirmed_age_s=replica.confirmed_age_s,
        allow_private=settings.allow_private_webhooks,
        allow_http=settings.webhook_allow_http,
        use_env_proxy=settings.webhook_use_env_proxy,
        client_config=connection_config(args.kafka_config_file),
    )


CLUSTER_TIMEOUT_S = 5.0


def start_durability_check(
    args: argparse.Namespace, metrics: Metrics, stopped: threading.Event
) -> None:
    """Checks the topics in a thread of its own, because Kafka may not answer yet."""
    from patternstudio.runtime.kafka_config import connection_config
    from patternstudio.runtime.topic_checks import ask_cluster, check_durability

    config = connection_config(args.kafka_config_file)
    describe = ask_cluster(args.bootstrap, config, CLUSTER_TIMEOUT_S)
    topics = [events_source(args)[0], args.rules_topic, args.alerts_topic]
    if args.config_topic is not None:
        topics += [args.config_topic, args.webhooks_topic]

    def check() -> None:
        metrics.topics_not_durable = check_durability(
            topics, describe, stop=stopped.is_set, sleep=stopped.wait
        )

    threading.Thread(target=check, name="durability", daemon=True).start()


def start_certificate_watch(
    args: argparse.Namespace, metrics: Metrics, served: Path | None = None
) -> CertificateWatch | None:
    """The certificate files of the connection to Kafka and of ``--tls-cert`` (or ``served``, the
    self-signed one) in the metrics, and a warning now and once a day for one that ends within 30
    days. ``None`` if there are none."""
    served = args.tls_cert if served is None else served
    tls = [] if served is None else [served]
    if args.embedded and not tls:
        return None
    from patternstudio.runtime.certificates import CertificateWatch, certificate_files

    configs = []
    if not args.embedded:
        from patternstudio.runtime.kafka_config import connection_config

        configs.append(connection_config(args.kafka_config_file))
    watch = CertificateWatch(certificate_files(configs, extra=tls))
    metrics.certificates = watch
    watch.start()
    return watch


def build_server(
    app: FastAPI, settings: Settings, *, host: str, port: int, tls: ssl.SSLContext | None
) -> ApiServer:
    """The server of ``serve``, with its limits."""
    import uvicorn

    from patternstudio.api.server import ApiServer

    return ApiServer(
        uvicorn.Config(
            app,
            host=host,
            port=port,
            log_config=None,  # ours, see SafeFormatter
            access_log=False,
            lifespan="on",
            http="h11",  # the protocol whose slow connections ApiServer closes
            loop="asyncio",  # whose TLS handshake ApiServer limits, also where uvloop is installed
            limit_concurrency=settings.max_connections,
            timeout_keep_alive=settings.keep_alive_s,
            timeout_graceful_shutdown=graceful_timeout_s(settings),
        ),
        head_timeout_s=settings.request_head_timeout_s,
        body_timeout_s=settings.request_body_timeout_s,
        read_timeout_s=settings.response_read_timeout_s,
        tls=tls,
    )


def serve(args: argparse.Namespace, settings: Settings) -> int:
    """Run the server until a signal; returns the exit code (see the module doc)."""
    from patternstudio.runtime.kafka import KafkaUnavailableError
    from patternstudio.runtime.kafka_config import connection_config, principal, refused_config

    try:
        from patternstudio.api.app import create_app
        from patternstudio.api.server import TlsFileError, tls_context
        from patternstudio.api.tls import is_loopback
    except ImportError:
        print("error: the API needs pip install patternstudio[api]", file=sys.stderr)
        return EXIT_NO_EXTRA
    import sqlite3

    from patternstudio.api.scopes import MIN_SECRET_CHARS, short_secrets
    from patternstudio.api.store import StoreError

    _configure_logging()
    tls = None
    files: tuple[Path, Path] | None = None
    if args.tls_self_signed:
        try:
            files = self_signed(args)
        except ImportError:
            print("error: --tls-self-signed needs pip install patternstudio[api]", file=sys.stderr)
            return EXIT_NO_EXTRA
        except OSError as exc:
            reason = exc.strerror or type(exc).__name__
            place = exc.filename or args.tls_dir
            print(
                f"error: the self-signed certificate cannot be kept in {place}: {reason}",
                file=sys.stderr,
            )
            return EXIT_FAILURE
    elif args.tls_cert is not None:
        files = args.tls_cert, args.tls_key
    if files is not None:
        try:
            tls = tls_context(*files)
        except TlsFileError as exc:
            print(f"error: {exc}", file=sys.stderr)
            return EXIT_FAILURE
    elif not is_loopback(args.host):  # --insecure-http, or main would have refused it
        log.warning(
            "--insecure-http: plain HTTP on %s, which is not a loopback address. Only a proxy in "
            "front that ends TLS keeps the tokens from being read on the way",
            args.host,
        )
    if not settings.tokens and not settings.auth_disabled:
        log.warning(
            "no tokens (PATTERNSTUDIO_API_TOKENS and PATTERNSTUDIO_API_TOKENS_FILE give none): "
            "every request but health gets 401"
        )
    if settings.auth_disabled:
        log.warning("PATTERNSTUDIO_API_AUTH_DISABLED is set: every route is open, without a token")
    elif short := short_secrets(settings.tokens)[0]:  # named ones: create_app warns
        log.warning(
            "%d token(s) have less than %d characters: use long random ones",
            short,
            MIN_SECRET_CHARS,
        )
    try:
        if not args.embedded:  # the brokers' answer to a wrong password does not say whose it is
            user = principal(connection_config(args.kafka_config_file))
            log.info("connecting to Kafka at %s as %s", args.bootstrap, user)
        signer = None if args.embedded else rule_signer(settings)
        if signer is not None:
            log.info("the records of the rules topic are signed with the key %s", signer.key_id)
        elif not args.embedded:
            log.warning(
                "the records of the rules topic are not signed: workers with --rules-public-key "
                "refuse them. Give the private key in %s",
                RULES_KEY_VARIABLE,
            )
        replica = build_replica(args, settings, signer)
        backend = build_backend(args, settings, replica, signer)
        delivery = build_delivery(args, settings, replica, backend)
        incidents = build_incidents(args)
    except KafkaUnavailableError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_NO_EXTRA
    except ValueError as exc:  # of the Kafka options; names no value
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_USAGE
    except Exception as exc:  # the client library refused an option
        why = refused_config(exc, connection_config(args.kafka_config_file))
        if why is None:
            raise
        print(f"error: {why}", file=sys.stderr)
        return EXIT_USAGE
    try:
        app = create_app(
            settings, backend=backend, replica=replica, delivery=delivery, incidents=incidents
        )
    except (sqlite3.Error, StoreError) as exc:
        log.error("the rule database could not be opened: %s", type(exc).__name__)
        return EXIT_FAILURE
    except ValueError as exc:  # a secret key of the database: names files and key ids only
        log.error("the server did not start: %s", exc)
        return EXIT_FAILURE
    server = build_server(app, settings, host=args.host, port=args.port, tls=tls)

    def on_signal(signum: int, frame: object) -> None:
        server.should_exit = True
        if replica is not None:
            replica.cancel()  # before uvicorn has its own handlers; see ApiServer.handle_exit

    # uvicorn has its own handlers while it serves; after a clean stop it restores these and
    # raises the signal again, which must not turn the exit code into a failure
    for name in ("SIGINT", "SIGTERM", "SIGBREAK"):
        if hasattr(signal, name):
            signal.signal(getattr(signal, name), on_signal)
    stopped = threading.Event()
    if not args.embedded:
        start_durability_check(args, app.state.metrics, stopped)
    certificates = start_certificate_watch(
        args, app.state.metrics, None if files is None else files[0]
    )
    # A start that a signal ended is a clean stop. When a start fails, newer versions of uvicorn
    # raise SystemExit with codes of their own (its 3 is not ours); older ones, like 0.30, return
    ended = False
    try:
        server.run()
    except SystemExit:
        ended = True
    finally:
        stopped.set()
        if certificates is not None:
            certificates.stop()
        app.state.close_database()
    cancelled = replica is not None and replica.cancelled  # by a signal, during the start
    if replica is not None and replica.refused_setting and not cancelled:
        return EXIT_USAGE
    return EXIT_OK if cancelled or (server.started and not ended) else EXIT_FAILURE


def self_signed(args: argparse.Namespace) -> tuple[Path, Path]:
    """The self-signed certificate and key of ``--tls-self-signed``, made if needed; prints the
    certificate's file and fingerprint, at every start."""
    from datetime import UTC, datetime

    from patternstudio.api.tls import default_names, ensure_self_signed

    names = args.tls_name or default_names()
    made = ensure_self_signed(
        args.tls_dir, names, datetime.now(UTC), keep_other_names=args.tls_name is None
    )
    what = "made now" if made.renewed else "kept from an earlier start"
    print(
        f"TLS: self-signed certificate {made.cert} ({what}) for {', '.join(made.names)}; "
        f"SHA-256 fingerprint {made.fingerprint_sha256}",
        flush=True,
    )
    return made.cert, made.key


def export(args: argparse.Namespace) -> int:
    """``export-db``; returns the exit code."""
    import sqlite3

    from patternstudio.api import config_transfer
    from patternstudio.runtime.contracts import SourceError
    from patternstudio.runtime.kafka import KafkaUnavailableError
    from patternstudio.runtime.kafka_config import connection_config

    _configure_logging()
    path: Path = args.file
    if path.exists():
        print(f"error: {path} exists; the export writes a new file only", file=sys.stderr)
        return EXIT_FAILURE
    try:
        config = connection_config(args.kafka_config_file)
        config_transfer.export_topic(args.bootstrap, args.config_topic, path, config=config)
    except KafkaUnavailableError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_NO_EXTRA
    except ValueError as exc:  # of the Kafka options; names no value
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_USAGE
    except (config_transfer.ExportRefused, SourceError, OSError, sqlite3.Error) as exc:
        log.error("the export failed: %s", exc)
        return EXIT_FAILURE
    return EXIT_OK


ROTATE_TIMEOUT_S = 60.0


def rotate_db(args: argparse.Namespace, settings: Settings) -> int:
    """``rotate-secret-key --db FILE``; returns the exit code."""
    import sqlite3

    from patternstudio.api.sqlite_webhooks import RotationRefused, key_file_of, rotate_secret_key

    _configure_logging()
    default = key_file_of(args.db)
    sources = [
        (settings.secret_key_file, KEY_VARIABLE),
        (settings.previous_secret_key_file, PREVIOUS_KEY_VARIABLE),
    ]
    if default.exists():
        sources.append((str(default), "the secret key file"))
    try:
        new = read_key(str(args.new), "--new")
        held = [read_key(path, what) for path, what in sources if path]
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_USAGE
    old = [key for key in held if key != new]
    try:
        done = rotate_secret_key(args.db, new, old)
    except RotationRefused as exc:
        log.error("the secret key was not changed: %s", exc)
        return EXIT_FAILURE
    except sqlite3.Error as exc:
        log.error("the secret key was not changed: %s", type(exc).__name__)
        return EXIT_FAILURE
    log.info(
        "database %s now uses the secret key %s (%s): %d webhooks were encrypted again. Start "
        "the server with it in %s",
        *(args.db, done.secret_key_id, args.new, done.webhooks, KEY_VARIABLE),
    )
    return EXIT_OK


def rotate(args: argparse.Namespace, settings: Settings) -> int:
    """``rotate-secret-key``; returns the exit code."""
    from patternstudio.api.config_reader import ConfigFollower
    from patternstudio.api.config_records import ConfigState
    from patternstudio.api.config_repair import StartRefused, rotate_secret_key
    from patternstudio.api.config_writer import (
        ConfigWriter,
        OutcomeUnknown,
        RecordTooLarge,
        RulesBusy,
        WriterUnavailable,
    )
    from patternstudio.api.secret_box import SecretBox, key_id
    from patternstudio.runtime.contracts import SourceError
    from patternstudio.runtime.kafka import KafkaUnavailableError
    from patternstudio.runtime.kafka_config import connection_config

    _configure_logging()
    try:
        new = read_key(str(args.new), "--new")
        held = [
            read_key(path, what)
            for path, what in (
                (settings.secret_key_file, KEY_VARIABLE),
                (settings.previous_secret_key_file, PREVIOUS_KEY_VARIABLE),
            )
            if path
        ]
        config = connection_config(args.kafka_config_file)
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_USAGE
    old = [key for key in held if key != new]
    if not old:
        print(
            f"error: the old key is needed in {KEY_VARIABLE} or {PREVIOUS_KEY_VARIABLE}, and it "
            f"must differ from the new one ({key_id(new)})",
            file=sys.stderr,
        )
        return EXIT_USAGE
    state = ConfigState(SecretBox(new, old[0]))
    try:
        reader = ConfigFollower(args.bootstrap, args.config_topic, state, config=config)
    except KafkaUnavailableError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_NO_EXTRA
    writer: ConfigWriter | None = None
    reader.start()
    try:
        if not reader.wait_loaded(ROTATE_TIMEOUT_S):
            raise StartRefused(
                reader.problem() or f"config topic {args.config_topic!r} was not read in time"
            )
        meta = state.meta
        rules_topic = "" if meta is None else meta.rules_topic  # no rule is written
        writer = ConfigWriter(
            args.bootstrap, args.config_topic, rules_topic, reader, client_config=config
        )
        done = rotate_secret_key(writer, timeout_s=ROTATE_TIMEOUT_S)
    except OutcomeUnknown as exc:
        log.error("the rotation may or may not have been made; run it again: %s", exc)
        return EXIT_FAILURE
    except (StartRefused, SourceError, RulesBusy, WriterUnavailable, RecordTooLarge) as exc:
        log.error("the secret key was not changed: %s", exc)
        return EXIT_FAILURE
    finally:
        if writer is not None:
            writer.close()
        reader.stop()
    if done.unreadable:
        log.warning(
            "webhooks whose records cannot be read keep the key they had (%d): %s",
            *(len(done.unreadable), ", ".join(done.unreadable)),
        )
    log.info(
        "config topic %r now uses the secret key %s: %d webhooks were encrypted again. Restart "
        "the instances with it in %s, without a previous key",
        *(args.config_topic, done.secret_key_id, done.webhooks, KEY_VARIABLE),
    )
    return EXIT_OK


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)  # exits with 2 on invalid arguments
    from patternstudio.runtime import tier_guard

    tier_guard.use(tier_guard.API)  # the client id of every Kafka client of this process (R36)
    if args.command == "upgrade-check":
        from patternstudio.api import upgrade_check

        return upgrade_check.main(args.file, as_json=args.json)
    if args.command == "export-db":
        return export(args)
    try:
        settings = Settings.from_env()
    except ValueError as exc:  # names the variable, not its value
        parser.error(str(exc))
    if args.command == "rotate-secret-key":
        problem = rotate_problem(args, settings)
        if problem is not None:
            parser.error(problem)
        return rotate(args, settings) if args.db is None else rotate_db(args, settings)
    if args.db is not None:
        settings = replace(settings, db_path=args.db)
    if args.previous_secret_key_file is not None:
        settings = replace(settings, previous_secret_key_file=str(args.previous_secret_key_file))
    try:
        settings = with_event_time(args, settings)
    except ValueError as exc:
        parser.error(str(exc))
    if args.max_state_bytes is not None:
        if not args.embedded:
            parser.error(
                "--max-state-bytes is for --embedded: with Kafka the workers match, start them "
                "with --max-state-bytes"
            )
        settings = replace(settings, max_state_bytes=args.max_state_bytes)
    elif settings.max_state_bytes is not None and not args.embedded:
        log.warning(
            "PATTERNSTUDIO_API_MAX_STATE_BYTES is ignored with Kafka: the workers match, start "
            "them with --max-state-bytes"
        )
    problem = topic_problem(args, settings)
    if problem is not None:
        parser.error(problem)
    problem = tls_problem(args, settings)
    if problem is not None:
        parser.error(problem)
    return serve(args, settings)


if __name__ == "__main__":  # required: dry-run children are spawned and import this module
    sys.exit(main())

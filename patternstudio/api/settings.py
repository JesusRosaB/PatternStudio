"""API settings. Tokens are never shown in ``repr``/``str``."""

from __future__ import annotations

import logging
import math
import os
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any, Literal

from patternstudio.api.scopes import parse_tokens, read_token_file, token_items, tokens_of
from patternstudio.engine.matcher import DEFAULT_MAX_RUN_EVENTS_CAP
from patternstudio.nl.gemini import DEFAULT_MODEL as DEFAULT_AI_MODEL
from patternstudio.runtime.decode import DEFAULT_MAX_FUTURE_SKEW_MS
from patternstudio.runtime.watermark import EventTimeWatermark

MIN_ALERT_BUFFER_BYTES = 1_048_576
AI_PROVIDERS = frozenset({"", "gemini"})
_AI_MODEL_RE = re.compile(r"[A-Za-z0-9._/-]{1,100}")
_AT_LEAST_1 = (
    "max_body_bytes",
    "max_ingest_bytes",
    "max_ingest_batch",
    "max_dryrun_events",
    "max_rule_bytes",
    "max_event_bytes",
    "max_event_string_len",
    "max_rules",
    "max_routed_topics",
    "max_rule_versions",
    "alert_buffer",
    "alert_log_max",
    "max_connections",
    "keep_alive_s",
    "max_run_events_cap",
)
_TRUE = {"1", "true", "yes", "on"}
_FALSE = {"0", "false", "no", "off"}


def _csv(value: str) -> tuple[str, ...]:
    return tuple(p.strip() for p in value.split(",") if p.strip())


def _once(value: str, p: str) -> bool:
    """Only the word ``once``: a flag that reads as "on" would be easy to leave on."""
    value = value.strip().lower()
    if value not in ("", "once"):
        raise ValueError(f"{p}RULES_SIGN_UNSIGNED must be 'once' or empty, not {value!r}")
    return value == "once"


def _tokens(env: Mapping[str, str], p: str) -> tuple[str, ...]:
    """The token items of the variable and of the file, checked one source at a time so that an
    error names where the item is (never its secret)."""
    items: tuple[str, ...] = ()
    sources: list[tuple[str, str, Literal["env", "file"]]] = [
        (p + "TOKENS", env.get(p + "TOKENS", ""), "env")
    ]
    path = env.get(p + "TOKENS_FILE", "").strip()
    if path:
        sources.append((f"{p}TOKENS_FILE {path}", read_token_file(path, p + "TOKENS_FILE"), "file"))
    for where, text, source in sources:
        try:
            parse_tokens(text, source=source)
        except ValueError as exc:
            raise ValueError(f"{where}: {exc}") from None
        items += token_items(text, source)
    return items


@dataclass(frozen=True)
class Settings:
    # items of PATTERNSTUDIO_API_TOKENS and of the lines of PATTERNSTUDIO_API_TOKENS_FILE, each
    # ``name:scope+scope:secret`` or a token without ``:`` (scope admin): see ``api/scopes.py``
    tokens: tuple[str, ...] = field(default=(), repr=False)
    auth_disabled: bool = False
    console: bool = True  # serve the web console at /ui/ (its static files need no token)
    max_body_bytes: int = 1_048_576
    # the bodies of ingestion requests that are read, parsed or wait for the broker, together. Each
    # byte of a body takes several in memory while it waits (parsed, and queued for the broker)
    max_ingest_bytes: int = 64 * 1024 * 1024
    max_ingest_batch: int = 1000
    max_dryrun_events: int = 10_000
    max_rule_bytes: int = 262_144
    max_event_bytes: int = 65_536
    max_event_string_len: int = 256
    max_rules: int = 1000
    # Kafka with --config-topic: the routed topics that the APIs make at most (R28; each has the
    # partitions and replicas of the events topic); then 409 route_limit
    max_routed_topics: int = 20
    max_rule_versions: int = 100  # kept per rule, the current one included
    alert_buffer: int = 10_000
    alert_buffer_bytes: int = 64 * 1024 * 1024
    # one server with --db: the newest alerts kept in the alert log of the SQLite file (R23)
    alert_log_max: int = 10_000
    # one server with --db: the engine snapshot is written this often, when its state changed (R23)
    snapshot_interval_s: float = 5.0
    # R24: an alert whose match_id came before in the alerts topic within this many seconds of its
    # ts_ms is a repeat, and dropped by GET /v2/alerts, the stream and the webhooks
    alert_dedup_window_s: float = 900.0
    ingest_batch_budget_s: float = 5.0
    # Kafka backend: how long the events of a request may wait for the broker
    ingest_timeout_s: float = 10.0
    state_ttl_ms: int | None = None  # embedded engine: drop partitions idle for this long
    # embedded engine: reject events whose time is further ahead of the clock than this
    max_future_skew_ms: int = DEFAULT_MAX_FUTURE_SKEW_MS
    # R26: a rule may state a max_run_events up to this (else 422 max_run_events_above_cap); the
    # embedded engine and dry-run clamp a larger one (a rule stored under a higher cap) to it
    max_run_events_cap: int = DEFAULT_MAX_RUN_EVENTS_CAP
    # R30, one server: most bytes of engine state (estimated); past it the keys updated longest ago
    # are shed. None: 60 % of the memory limit of the container (``default_state_limit``), no limit
    # without one
    max_state_bytes: int | None = None
    # R27, one server: the event-time watermark of a worker with --event-time, with its options
    # (``--max-out-of-orderness-ms``, 0 when unset, and ``--idle-timeout-ms``); off: processing time
    event_time: bool = False
    max_out_of_orderness_ms: int | None = None
    idle_timeout_ms: int | None = None
    # Kafka backend: the event fields that make the message key. A rule runs only if its
    # partition_by contains all of them; () gives every event one constant key (one partition,
    # so one worker does all the matching) and then only rules without partition_by run.
    event_key_fields: tuple[str, ...] = ()
    db_path: str = ":memory:"
    # R18: the key that seals webhook secrets at rest (``api/secret_box.py``), and during a
    # rotation the one before it, which still opens the secrets it sealed
    secret_key_file: str = ""
    previous_secret_key_file: str = ""
    # R19: the Ed25519 private key (PEM) that signs every record of the rules topic; workers with
    # --rules-public-key run only signed ones
    rules_signing_key_file: str = ""
    # for a new pair: the public key (PEM) of the pair before; the records that it signed are
    # signed again at the start, and no other record of a rule (docs "Signed rules")
    rules_previous_public_key_file: str = ""
    # step 3 of the upgrade from 2.1, one start: sign the unsigned rules of the config topic while
    # no record is signed yet ("once"; docs "Signed rules")
    rules_sign_unsigned: bool = False
    cors_origins: tuple[str, ...] = ()
    allow_private_webhooks: bool = False  # let webhooks reach loopback and private addresses
    # True: webhooks go through http_proxy/https_proxy of the environment. This weakens the
    # protection against DNS rebinding: the proxy resolves the host again, after our check.
    webhook_use_env_proxy: bool = False
    # D5: webhooks may use http:// beyond loopback (their alerts and headers travel unencrypted)
    webhook_allow_http: bool = False
    sse_heartbeat_s: float = 15.0
    sse_send_timeout_s: float = 10.0  # a stream client that takes no data for this long is cut
    # the server started by ``serve``: open connections (alert streams included), and how long a
    # client may take to send the head and the body of a request, and to send the next request
    max_connections: int = 256
    request_head_timeout_s: float = 10.0
    request_body_timeout_s: float = 30.0
    response_read_timeout_s: float = 30.0  # to make room when the send buffer is full
    keep_alive_s: int = 5
    rule_lock_timeout_s: float = 5.0  # how long a rule change waits for another one (then 503)
    dryrun_timeout_s: float = 10.0
    dryrun_max_concurrent: int = 2
    ai_provider: str = ""  # "" = none (503 ai_not_configured), "gemini"
    ai_rate_per_min: int = 10  # per token id
    ai_burst: int = 5
    ai_max_attempts: int = 3
    ai_timeout_s: float = 20.0
    ai_model: str = DEFAULT_AI_MODEL  # 1-100 chars of [A-Za-z0-9._/-]
    ai_max_text_chars: int = 2000
    ai_max_concurrent: int = 4  # in-flight generations; more get 429 busy
    # test hook: replaces the dry-run child entry point (must be a picklable module-level function)
    dryrun_child_target: Callable[[Any, bytes], None] | None = field(
        default=None, repr=False, compare=False
    )

    def __post_init__(self) -> None:
        tokens_of(self.tokens)  # raises ValueError for a bad item or two with one name or secret
        for name in _AT_LEAST_1:
            if getattr(self, name) < 1:
                raise ValueError(f"{name} must be >= 1")
        if self.max_ingest_bytes < self.max_body_bytes:
            raise ValueError(
                "max_ingest_bytes (MAX_INGEST_BYTES) must be >= max_body_bytes (MAX_BODY_BYTES)"
            )
        if not math.isfinite(self.dryrun_timeout_s) or self.dryrun_timeout_s <= 0:
            raise ValueError("dryrun_timeout_s must be a finite number > 0")
        if not 0 < self.rule_lock_timeout_s <= 3600:  # a lock refuses very long waits
            raise ValueError("rule_lock_timeout_s must be > 0 and at most 3600")
        if self.dryrun_max_concurrent < 1:
            raise ValueError("dryrun_max_concurrent must be >= 1")
        if not 0 < self.snapshot_interval_s <= 3600:
            raise ValueError("snapshot_interval_s must be > 0 and at most 3600")
        if not math.isfinite(self.alert_dedup_window_s) or self.alert_dedup_window_s < 0.001:
            raise ValueError("alert_dedup_window_s must be a finite number of at least 0.001")
        if not math.isfinite(self.ingest_batch_budget_s) or self.ingest_batch_budget_s <= 0:
            raise ValueError("ingest_batch_budget_s must be a finite number > 0")
        if not 0 < self.ingest_timeout_s <= 120:
            raise ValueError("ingest_timeout_s must be > 0 and at most 120")
        if not math.isfinite(self.sse_heartbeat_s) or self.sse_heartbeat_s <= 0:
            raise ValueError("sse_heartbeat_s must be a finite number > 0")
        if not math.isfinite(self.sse_send_timeout_s) or self.sse_send_timeout_s <= 0:
            raise ValueError("sse_send_timeout_s must be a finite number > 0")
        if not math.isfinite(self.request_head_timeout_s) or self.request_head_timeout_s <= 0:
            raise ValueError("request_head_timeout_s must be a finite number > 0")
        if not math.isfinite(self.request_body_timeout_s) or self.request_body_timeout_s <= 0:
            raise ValueError("request_body_timeout_s must be a finite number > 0")
        if not math.isfinite(self.response_read_timeout_s) or self.response_read_timeout_s <= 0:
            raise ValueError("response_read_timeout_s must be a finite number > 0")
        if self.ai_provider not in AI_PROVIDERS:
            raise ValueError(f"ai_provider must be one of {sorted(AI_PROVIDERS)}")
        if self.ai_rate_per_min < 1 or self.ai_burst < 1 or self.ai_max_concurrent < 1:
            raise ValueError("ai_rate_per_min, ai_burst and ai_max_concurrent must be >= 1")
        if not 1 <= self.ai_max_attempts <= 5:
            raise ValueError("ai_max_attempts must be between 1 and 5")
        if not math.isfinite(self.ai_timeout_s) or self.ai_timeout_s <= 0:
            raise ValueError("ai_timeout_s must be a finite number > 0")
        if not _AI_MODEL_RE.fullmatch(self.ai_model):
            raise ValueError("ai_model must be 1-100 characters of A-Z a-z 0-9 . _ / -")
        if self.ai_max_text_chars < 1:
            raise ValueError("ai_max_text_chars must be >= 1")
        if self.state_ttl_ms is not None and self.state_ttl_ms < 1:
            raise ValueError("state_ttl_ms must be >= 1 when set")
        if self.max_future_skew_ms < 0:
            raise ValueError("max_future_skew_ms must be >= 0")
        if self.max_out_of_orderness_ms is not None and self.max_out_of_orderness_ms < 0:
            raise ValueError("max_out_of_orderness_ms must be >= 0")
        if self.idle_timeout_ms is not None and self.idle_timeout_ms < 1:
            raise ValueError("idle_timeout_ms must be >= 1")
        if not self.event_time and (
            self.max_out_of_orderness_ms is not None or self.idle_timeout_ms is not None
        ):
            raise ValueError(
                "max_out_of_orderness_ms and idle_timeout_ms need event time "
                "(--event-time or PATTERNSTUDIO_API_EVENT_TIME)"
            )
        if self.alert_buffer_bytes < MIN_ALERT_BUFFER_BYTES:
            raise ValueError(f"alert_buffer_bytes must be >= {MIN_ALERT_BUFFER_BYTES}")

    def watermark_policy(self) -> EventTimeWatermark | None:
        """The event-time watermark of one server, as a worker makes it; ``None``: processing
        time."""
        if not self.event_time:
            return None
        bound = self.max_out_of_orderness_ms
        return EventTimeWatermark(
            max_out_of_orderness_ms=0 if bound is None else bound,
            idle_timeout_ms=self.idle_timeout_ms,
        )

    @property
    def alert_dedup_window_ms(self) -> int:
        return round(self.alert_dedup_window_s * 1000)

    @property
    def ingest_places(self) -> int:
        """How many ingestion requests may run or wait at once."""
        return max(1, self.max_connections // 2)

    @classmethod
    def from_env(cls, env: Mapping[str, str] = os.environ) -> Settings:
        d = cls()
        p = "PATTERNSTUDIO_API_"

        def flag(name: str) -> bool:
            return env.get(p + name, "").strip().lower() in _TRUE

        def switch(name: str, default: bool) -> bool:
            raw = env.get(p + name, "").strip().lower()
            if raw and raw not in _TRUE | _FALSE:
                raise ValueError(f"{p + name} must be 1/true or 0/false")
            return raw in _TRUE if raw else default

        def num(name: str, default: int) -> int:
            raw = env.get(p + name)
            if raw is None or not raw.strip():
                return default
            try:
                return int(raw)
            except ValueError:
                raise ValueError(f"{p + name} must be an integer") from None

        def optional(name: str) -> int | None:
            return num(name, 0) if env.get(p + name, "").strip() else None

        def seconds(name: str, default: float) -> float:
            raw = env.get(p + name)
            try:
                value = float(raw) if raw and raw.strip() else default
            except ValueError:
                raise ValueError(f"{p + name} must be a number") from None
            if not math.isfinite(value) or value <= 0:
                raise ValueError(f"{p + name} must be a finite number > 0")
            return value

        if env.get(p + "MAX_RUN_EVENTS", "").strip():
            raise ValueError(
                f"{p}MAX_RUN_EVENTS is gone: each rule states its max_run_events now, and "
                f"{p}MAX_RUN_EVENTS_CAP is the most that a rule may state"
            )
        max_conc = num("DRYRUN_MAX_CONCURRENT", d.dryrun_max_concurrent)
        if max_conc < 1:
            raise ValueError(f"{p}DRYRUN_MAX_CONCURRENT must be >= 1")
        ttl = num("STATE_TTL_MS", 0) if env.get(p + "STATE_TTL_MS", "").strip() else None
        if ttl is not None and ttl < 1:
            raise ValueError(f"{p}STATE_TTL_MS must be >= 1")
        state_bytes = optional("MAX_STATE_BYTES")
        if state_bytes is not None and state_bytes < 1:
            raise ValueError(f"{p}MAX_STATE_BYTES must be >= 1")
        skew = num("MAX_FUTURE_SKEW_MS", d.max_future_skew_ms)
        if skew < 0:
            raise ValueError(f"{p}MAX_FUTURE_SKEW_MS must be >= 0")
        bound = optional("MAX_OUT_OF_ORDERNESS_MS")
        lateness = optional("LATENESS_MS")  # the deprecated name of the worker's option, too
        if lateness is not None:
            logging.getLogger("patternstudio.api").warning(
                "%sLATENESS_MS is deprecated: use %sMAX_OUT_OF_ORDERNESS_MS", p, p
            )
            if bound is not None and bound != lateness:
                raise ValueError(f"{p}LATENESS_MS and {p}MAX_OUT_OF_ORDERNESS_MS disagree")
            bound = lateness
        buffer_bytes = num("ALERT_BUFFER_BYTES", d.alert_buffer_bytes)
        if buffer_bytes < MIN_ALERT_BUFFER_BYTES:
            raise ValueError(f"{p}ALERT_BUFFER_BYTES must be >= {MIN_ALERT_BUFFER_BYTES}")

        return cls(
            tokens=_tokens(env, p),
            auth_disabled=flag("AUTH_DISABLED"),
            console=switch("CONSOLE", d.console),
            max_body_bytes=num("MAX_BODY_BYTES", d.max_body_bytes),
            max_ingest_bytes=num("MAX_INGEST_BYTES", d.max_ingest_bytes),
            max_ingest_batch=num("MAX_INGEST_BATCH", d.max_ingest_batch),
            max_dryrun_events=num("MAX_DRYRUN_EVENTS", d.max_dryrun_events),
            max_rule_bytes=num("MAX_RULE_BYTES", d.max_rule_bytes),
            max_event_bytes=num("MAX_EVENT_BYTES", d.max_event_bytes),
            max_event_string_len=num("MAX_EVENT_STRING_LEN", d.max_event_string_len),
            max_rules=num("MAX_RULES", d.max_rules),
            max_routed_topics=num("MAX_ROUTED_TOPICS", d.max_routed_topics),
            max_rule_versions=num("MAX_RULE_VERSIONS", d.max_rule_versions),
            alert_buffer=num("ALERT_BUFFER", d.alert_buffer),
            alert_buffer_bytes=buffer_bytes,
            alert_log_max=num("ALERT_LOG_MAX", d.alert_log_max),
            snapshot_interval_s=seconds("SNAPSHOT_INTERVAL_S", d.snapshot_interval_s),
            alert_dedup_window_s=seconds("ALERT_DEDUP_WINDOW_S", d.alert_dedup_window_s),
            ingest_batch_budget_s=seconds("INGEST_BATCH_BUDGET_S", d.ingest_batch_budget_s),
            ingest_timeout_s=seconds("INGEST_TIMEOUT_S", d.ingest_timeout_s),
            state_ttl_ms=ttl,
            max_future_skew_ms=skew,
            max_run_events_cap=num("MAX_RUN_EVENTS_CAP", d.max_run_events_cap),
            max_state_bytes=state_bytes,
            event_time=switch("EVENT_TIME", d.event_time),
            max_out_of_orderness_ms=bound,
            idle_timeout_ms=optional("IDLE_TIMEOUT_MS"),
            event_key_fields=_csv(env.get(p + "EVENT_KEY_FIELDS", "")),
            db_path=env.get(p + "DB", d.db_path),
            secret_key_file=env.get(p + "SECRET_KEY_FILE", "").strip(),
            previous_secret_key_file=env.get(p + "PREVIOUS_SECRET_KEY_FILE", "").strip(),
            rules_signing_key_file=env.get(p + "RULES_SIGNING_KEY_FILE", "").strip(),
            rules_previous_public_key_file=env.get(
                p + "RULES_PREVIOUS_PUBLIC_KEY_FILE", ""
            ).strip(),
            rules_sign_unsigned=_once(env.get(p + "RULES_SIGN_UNSIGNED", ""), p),
            cors_origins=_csv(env.get(p + "CORS", "")),
            allow_private_webhooks=flag("ALLOW_PRIVATE_WEBHOOKS"),
            webhook_use_env_proxy=flag("WEBHOOK_USE_ENV_PROXY"),
            webhook_allow_http=flag("WEBHOOK_ALLOW_HTTP"),
            sse_heartbeat_s=seconds("SSE_HEARTBEAT_S", d.sse_heartbeat_s),
            sse_send_timeout_s=seconds("SSE_SEND_TIMEOUT_S", d.sse_send_timeout_s),
            max_connections=num("MAX_CONNECTIONS", d.max_connections),
            request_head_timeout_s=seconds("REQUEST_HEAD_TIMEOUT_S", d.request_head_timeout_s),
            request_body_timeout_s=seconds("REQUEST_BODY_TIMEOUT_S", d.request_body_timeout_s),
            response_read_timeout_s=seconds("RESPONSE_READ_TIMEOUT_S", d.response_read_timeout_s),
            keep_alive_s=num("KEEP_ALIVE_S", d.keep_alive_s),
            rule_lock_timeout_s=seconds("RULE_LOCK_TIMEOUT_S", d.rule_lock_timeout_s),
            dryrun_timeout_s=seconds("DRYRUN_TIMEOUT_S", d.dryrun_timeout_s),
            dryrun_max_concurrent=max_conc,
            ai_provider=env.get(p + "AI_PROVIDER", d.ai_provider).strip().lower(),
            ai_rate_per_min=num("AI_RATE_PER_MIN", d.ai_rate_per_min),
            ai_burst=num("AI_BURST", d.ai_burst),
            ai_max_attempts=num("AI_MAX_ATTEMPTS", d.ai_max_attempts),
            ai_timeout_s=seconds("AI_TIMEOUT_S", d.ai_timeout_s),
            ai_model=env.get(p + "AI_MODEL", d.ai_model).strip(),
            ai_max_text_chars=num("AI_MAX_TEXT_CHARS", d.ai_max_text_chars),
            ai_max_concurrent=num("AI_MAX_CONCURRENT", d.ai_max_concurrent),
        )

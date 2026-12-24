"""API settings. Tokens are never shown in ``repr``/``str``."""

from __future__ import annotations

import math
import os
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any

_TRUE = {"1", "true", "yes", "on"}


def _csv(value: str) -> tuple[str, ...]:
    return tuple(p.strip() for p in value.split(",") if p.strip())


@dataclass(frozen=True)
class Settings:
    tokens: tuple[str, ...] = field(default=(), repr=False)
    auth_disabled: bool = False
    max_body_bytes: int = 1_048_576
    max_ingest_batch: int = 1000
    max_dryrun_events: int = 10_000
    max_rule_bytes: int = 262_144
    max_event_bytes: int = 65_536
    max_event_string_len: int = 256
    max_rules: int = 1000
    alert_buffer: int = 10_000
    v1_key_field: str = "sensor_id"
    db_path: str = ":memory:"
    cors_origins: tuple[str, ...] = ()
    dryrun_timeout_s: float = 10.0
    dryrun_max_concurrent: int = 2
    # test hook: replaces the dry-run child entry point (must be a picklable module-level function)
    dryrun_child_target: Callable[[Any, bytes], None] | None = field(
        default=None, repr=False, compare=False
    )

    def __post_init__(self) -> None:
        if not math.isfinite(self.dryrun_timeout_s) or self.dryrun_timeout_s <= 0:
            raise ValueError("dryrun_timeout_s must be a finite number > 0")
        if self.dryrun_max_concurrent < 1:
            raise ValueError("dryrun_max_concurrent must be >= 1")

    @classmethod
    def from_env(cls, env: Mapping[str, str] = os.environ) -> Settings:
        d = cls()
        p = "PATTERNSTUDIO_API_"

        def num(name: str, default: int) -> int:
            raw = env.get(p + name)
            if raw is None or not raw.strip():
                return default
            try:
                return int(raw)
            except ValueError:
                raise ValueError(f"{p + name} must be an integer") from None

        raw_t = env.get(p + "DRYRUN_TIMEOUT_S")
        try:
            timeout = float(raw_t) if raw_t and raw_t.strip() else d.dryrun_timeout_s
        except ValueError:
            raise ValueError(f"{p}DRYRUN_TIMEOUT_S must be a number") from None
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError(f"{p}DRYRUN_TIMEOUT_S must be a finite number > 0")
        max_conc = num("DRYRUN_MAX_CONCURRENT", d.dryrun_max_concurrent)
        if max_conc < 1:
            raise ValueError(f"{p}DRYRUN_MAX_CONCURRENT must be >= 1")

        return cls(
            tokens=_csv(env.get(p + "TOKENS", "")),
            auth_disabled=env.get(p + "AUTH_DISABLED", "").strip().lower() in _TRUE,
            max_body_bytes=num("MAX_BODY_BYTES", d.max_body_bytes),
            max_ingest_batch=num("MAX_INGEST_BATCH", d.max_ingest_batch),
            max_dryrun_events=num("MAX_DRYRUN_EVENTS", d.max_dryrun_events),
            max_rule_bytes=num("MAX_RULE_BYTES", d.max_rule_bytes),
            max_event_bytes=num("MAX_EVENT_BYTES", d.max_event_bytes),
            max_event_string_len=num("MAX_EVENT_STRING_LEN", d.max_event_string_len),
            max_rules=num("MAX_RULES", d.max_rules),
            alert_buffer=num("ALERT_BUFFER", d.alert_buffer),
            v1_key_field=env.get(p + "V1_KEY_FIELD", d.v1_key_field),
            db_path=env.get(p + "DB", d.db_path),
            cors_origins=_csv(env.get(p + "CORS", "")),
            dryrun_timeout_s=timeout,
            dryrun_max_concurrent=max_conc,
        )

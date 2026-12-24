"""API settings. Tokens are never shown in ``repr``/``str``."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, fields

_TRUE = {"1", "true", "yes", "on"}


def _csv(value: str) -> tuple[str, ...]:
    return tuple(p.strip() for p in value.split(",") if p.strip())


@dataclass(frozen=True)
class Settings:
    tokens: tuple[str, ...] = ()
    auth_disabled: bool = False
    max_body_bytes: int = 1_048_576
    max_ingest_batch: int = 1000
    max_dryrun_events: int = 10_000
    max_rule_bytes: int = 262_144
    max_rules: int = 1000
    alert_buffer: int = 10_000
    v1_key_field: str = "sensor_id"
    db_path: str = ":memory:"
    cors_origins: tuple[str, ...] = ()

    def __repr__(self) -> str:
        parts = []
        for f in fields(self):
            value = getattr(self, f.name)
            if f.name == "tokens":
                value = f"<{len(self.tokens)} masked>"
                parts.append(f"tokens={value}")
            else:
                parts.append(f"{f.name}={value!r}")
        return f"Settings({', '.join(parts)})"

    __str__ = __repr__

    @classmethod
    def from_env(cls, env: Mapping[str, str] = os.environ) -> Settings:
        d = cls()
        p = "PATTERNSTUDIO_API_"

        def num(name: str, default: int) -> int:
            raw = env.get(p + name)
            return default if raw is None or not raw.strip() else int(raw)

        return cls(
            tokens=_csv(env.get(p + "TOKENS", "")),
            auth_disabled=env.get(p + "AUTH_DISABLED", "").strip().lower() in _TRUE,
            max_body_bytes=num("MAX_BODY_BYTES", d.max_body_bytes),
            max_ingest_batch=num("MAX_INGEST_BATCH", d.max_ingest_batch),
            max_dryrun_events=num("MAX_DRYRUN_EVENTS", d.max_dryrun_events),
            max_rule_bytes=num("MAX_RULE_BYTES", d.max_rule_bytes),
            max_rules=num("MAX_RULES", d.max_rules),
            alert_buffer=num("ALERT_BUFFER", d.alert_buffer),
            v1_key_field=env.get(p + "V1_KEY_FIELD", d.v1_key_field),
            db_path=env.get(p + "DB", d.db_path),
            cors_origins=_csv(env.get(p + "CORS", "")),
        )

"""The web console with example rules and a stand-in for the AI provider, to look at and to test.

    python scripts/console_demo.py            # then open http://127.0.0.1:8010/ui/

Everything is in memory, no model is called and nothing leaves this computer: the "assistant" knows
one rule (three failed logins) and a few changes to it (a time limit, a severity, a cooldown).
It listens on 127.0.0.1 only, and the token is public: this is not for real use.
"""

from __future__ import annotations

import argparse
import json
import re
from typing import Any

import uvicorn

from patternstudio.api.app import create_app
from patternstudio.api.server import ApiServer
from patternstudio.api.settings import Settings
from patternstudio.api.store import MemoryRuleStore
from patternstudio.api.streams import MemoryStreamRegistry, StreamSchema
from patternstudio.ir.models import Rule

HOST = "127.0.0.1"
TOKEN = "demo-token"
MINUTE = 60_000

LOGINS: dict[str, Any] = {
    "ir_version": 2,
    "id": "failed-logins",
    "name": "Three failed logins",
    "description": "Someone may be guessing the password of a user.",
    "severity": "warning",
    "tags": ["security"],
    "partition_by": ["user"],
    "pattern": {
        "kind": "sequence",
        "within_ms": MINUTE,
        "steps": [
            {
                "event": {
                    "kind": "event",
                    "stream": "logins",
                    "alias": "failed",
                    "where": {"kind": "cmp", "field": "status", "op": "==", "value": "failure"},
                },
                "quantifier": {"min": 3, "max": 3},
            }
        ],
    },
}

EXAMPLES: list[dict[str, Any]] = [
    {
        "ir_version": 2,
        "id": "oven-too-hot",
        "name": "Oven too hot",
        "description": "The average temperature of an oven stays high.",
        "severity": "critical",
        "tags": ["plant"],
        "partition_by": ["oven_id"],
        "cooldown_ms": 10 * MINUTE,
        "pattern": {
            "kind": "window",
            "stream": "ovens",
            "window": {"type": "sliding", "size_ms": 5 * MINUTE},
            "field": "temperature",
            "agg": "avg",
            "op": ">",
            "value": 240,
        },
    },
    {
        "ir_version": 2,
        "id": "order-without-payment",
        "name": "Order without payment",
        "description": "Nobody paid the order in half an hour.",
        "severity": "info",
        "tags": ["shop"],
        "partition_by": ["order_id"],
        "pattern": {
            "kind": "sequence",
            "within_ms": 30 * MINUTE,
            "steps": [
                {"event": {"kind": "event", "stream": "orders", "alias": "order"}},
                {"event": {"kind": "event", "stream": "payments"}, "mode": "not"},
            ],
        },
    },
]

STREAMS = {
    "logins": StreamSchema({"user": "string", "status": "string", "ip": "string"}, "Logins"),
    "ovens": StreamSchema({"oven_id": "string", "temperature": "number"}, "Sensors of the ovens"),
}


class DemoProvider:
    """Answers by a few fixed rules, always the same for the same request."""

    def complete(self, system: str, user: str, *, timeout_s: float) -> str:
        del system, timeout_s
        current = re.search(r"<current_rule>\n(.*?)\n</current_rule>", user, re.DOTALL)
        request = re.search(r"<request>\n(.*?)\n</request>", user, re.DOTALL)
        text = request[1].lower() if request else ""
        if "nonsense" in text:
            return "I cannot make a rule of that."
        rule = json.loads(current[1]) if current else json.loads(json.dumps(LOGINS))
        if current:
            self._change(rule, text)
        return json.dumps(rule)

    @staticmethod
    def _change(rule: dict[str, Any], text: str) -> None:
        minutes = re.search(r"(\d+) minut", text)
        if minutes:
            ms = int(minutes[1]) * MINUTE
            pattern = rule["pattern"]
            if re.search(r"alert", text):
                rule["cooldown_ms"] = ms
            elif pattern["kind"] == "window":
                pattern["window"]["size_ms"] = ms
            else:
                pattern["within_ms"] = ms
        if re.search(r"cr[ií]tic", text):
            rule["severity"] = "critical"


def main() -> None:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    parser.add_argument("--port", type=int, default=8010)
    parser.add_argument("--no-ai", action="store_true", help="as a server without an AI provider")
    args = parser.parse_args()

    store = MemoryRuleStore()
    for rule in EXAMPLES:
        store.create(Rule.model_validate(rule))
    streams = MemoryStreamRegistry()
    for name, schema in STREAMS.items():
        streams.put(name, schema)
    settings = Settings(tokens=(TOKEN,), ai_rate_per_min=600, ai_burst=100)
    nl = None if args.no_ai else DemoProvider()
    app = create_app(settings, store=store, streams=streams, nl=nl)
    config = uvicorn.Config(app, host=HOST, port=args.port, http="h11", log_level="warning")
    print(f"PatternStudio console: http://{HOST}:{args.port}/ui/  token: {TOKEN}", flush=True)
    ApiServer(config).run()


if __name__ == "__main__":  # each dry-run starts a child process that imports this module
    main()

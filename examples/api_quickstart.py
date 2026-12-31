"""Tour of the ``/v2`` API with the Python SDK: validate, dry-run, deploy, ingest, read alerts.

From a clone, ``pip install -e ".[api,sdk]"``. Start a server in one terminal::

    export PATTERNSTUDIO_API_TOKENS=dev-token
    python -m patternstudio.api serve --embedded

and run this in another one, with the same token::

    export PATTERNSTUDIO_TOKEN=dev-token
    python examples/api_quickstart.py

(PowerShell: ``$env:PATTERNSTUDIO_API_TOKENS = "dev-token"`` and so on.)
``PATTERNSTUDIO_URL`` names another server (default ``http://127.0.0.1:8000``), or several instances
of one, separated by commas: the client goes on at the next one when one fails.
``PATTERNSTUDIO_CA``: the CA file to trust for ``https`` addresses of a private CA. The rule gets
a random id, so existing rules are not touched, and it is deleted at the end.
"""

from __future__ import annotations

import os
import sys
import time
import uuid
from typing import Any

from patternstudio.sdk import ApiClientError, Client, IngestError

ALERT_WAIT_S = 10.0


def overheating_rule(rule_id: str) -> dict[str, Any]:
    """Two readings above 80 of one sensor within a minute."""
    return {
        "ir_version": 3,
        "id": rule_id,
        "name": f"Overheating ({rule_id})",
        "severity": "critical",
        "partition_by": ["sensor_id"],
        "pattern": {
            "kind": "sequence",
            "within_ms": 60_000,
            "steps": [
                {
                    "event": {
                        "kind": "event",
                        "alias": "hot",
                        "where": {"kind": "cmp", "field": "temp", "op": ">", "value": 80},
                    },
                    "quantifier": {"min": 2, "max": 2},
                }
            ],
        },
    }


def wait_for_alert(client: Client, rule_id: str) -> dict[str, Any] | None:
    """Embedded, the alert is there when ``ingest`` returns; with Kafka it comes a bit later."""
    deadline = time.monotonic() + ALERT_WAIT_S
    while True:
        alerts: list[dict[str, Any]] = client.alerts(rule_id=rule_id)["alerts"]
        if alerts:
            return alerts[-1]
        if time.monotonic() > deadline:
            return None
        time.sleep(0.1)


def tour(client: Client) -> int:
    health = client.health()
    print(f"server {health['version']}: {health['status']}")

    rule_id = f"quickstart-{uuid.uuid4().hex[:8]}"
    rule = overheating_rule(rule_id)
    check = client.rules.validate(rule)
    if not check["valid"]:
        print(f"invalid rule: {check['errors']}", file=sys.stderr)
        return 1
    print(f"in words: {client.explain(rule)['summary']}")

    # no timestamps: the server uses its clock (in a dry-run, the event index in ms)
    events = [
        {"sensor_id": "s1", "temp": 85},
        {"sensor_id": "s2", "temp": 95},
        {"sensor_id": "s1", "temp": 60},
        {"sensor_id": "s1", "temp": 91},
    ]
    dry = client.dry_run(rule, events)
    print(f"dry-run: {len(dry['matches'])} match, nothing stored or deployed")

    stored = client.rules.create(rule)
    try:
        print(f"rule {rule_id}: version {stored['version']}, {stored['deploy_status']}")
        time.sleep(1)  # with Kafka, the workers get the rule a moment later than the API answers
        result = client.ingest(events)
        print(f"events: {result['accepted']} accepted, {len(result['rejected'])} rejected")
        if result["failed"]:  # valid, but not stored: these may be sent again
            print(f"not stored, to send again: {result['failed']}")
        for warning in result["warnings"]:
            print(f"warning: {warning}")
        alert = wait_for_alert(client, rule_id)
        if alert is None:
            print("no alert arrived", file=sys.stderr)
            return 1
        readings = [e["temp"] for e in alert["events"]["hot"]]
        print(f"alert: {alert['severity']}, sensor {alert['partition_key'][0]}, {readings}")
    finally:
        client.rules.delete(rule_id)
    print("rule deleted")
    print(f"answered by {client.base_url}")
    return 0


def main() -> int:
    token = os.environ.get("PATTERNSTUDIO_TOKEN", "")
    if not token:
        print("set PATTERNSTUDIO_TOKEN to one of the server's tokens", file=sys.stderr)
        return 2
    urls = os.environ.get("PATTERNSTUDIO_URL", "http://127.0.0.1:8000")
    addresses = [url.strip() for url in urls.split(",") if url.strip()]
    ca = os.environ.get("PATTERNSTUDIO_CA") or None
    try:
        with Client(addresses, token, verify=ca) as client:
            return tour(client)
    except (ApiClientError, IngestError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())

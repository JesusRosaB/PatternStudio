"""The four v1 templates, re-expressed as IR v2 rules (ids ``tpl_<key>``)."""

from __future__ import annotations

from typing import Any

from patternstudio.ir.compat_v1 import compile_v1
from patternstudio.ir.models import Rule

_V1: dict[str, dict[str, Any]] = {
    "high_temperature": {
        "name": "Alta Temperatura",
        "description": "Detecta temperatura sostenida alta",
        "severity": "warning",
        "window_type": "sliding",
        "logic": {
            "field": "temperature",
            "window_seconds": 60,
            "aggregator": "avg",
            "operator": ">",
            "value": 75,
        },
    },
    "rapid_spike": {
        "name": "Pico Rápido",
        "description": "Detecta incremento brusco",
        "severity": "critical",
        "window_type": "tumbling",
        "logic": {
            "field": "value",
            "window_seconds": 30,
            "aggregator": "delta",
            "operator": ">",
            "value": 50,
        },
    },
    "user_journey": {
        "name": "Viaje del Usuario",
        "description": "Secuencia de acciones",
        "severity": "info",
        "window_type": "sequence",
        "logic": {
            "steps": [
                {"field": "action", "operator": "==", "value": "page_view"},
                {"field": "action", "operator": "==", "value": "add_to_cart"},
                {"field": "action", "operator": "==", "value": "checkout"},
            ],
            "within_seconds": 300,
        },
    },
}

# v1 "join" is not compilable (compat_v1 refuses it): expressed natively as a sequence whose
# second step references the first by order_id. On Kafka its two streams meet only in a shared
# events topic, and ``partition_by`` needs the event key fields, which the template cannot know.
_JOIN: dict[str, Any] = {
    "ir_version": 2,
    "id": "tpl_order_payment_join",
    "name": "Unión Pedido-Pago",
    "description": "Une pedidos con pagos. En Kafka: topic compartido y la clave en partition_by",
    "tags": [],
    "severity": "info",
    "partition_by": [],
    "pattern": {
        "kind": "sequence",
        "within_ms": 60000,
        "steps": [
            {"event": {"kind": "event", "stream": "order", "alias": "order"}},
            {
                "event": {
                    "kind": "event",
                    "stream": "payment",
                    "alias": "payment",
                    "where": {
                        "kind": "cmp",
                        "field": "order_id",
                        "op": "==",
                        "value": {"ref": "order.order_id"},
                    },
                }
            },
        ],
    },
}


def build_templates(key_field: str = "sensor_id") -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for key in ("high_temperature", "rapid_spike"):
        out[key] = _compiled(key, key_field)
    out["order_payment_join"] = Rule.model_validate(_JOIN).model_dump(mode="json")
    out["user_journey"] = _compiled("user_journey", key_field)
    return out


def _compiled(key: str, key_field: str) -> dict[str, Any]:
    raw = {"id": f"tpl_{key}", **_V1[key]}
    return compile_v1(raw, key_field=key_field).model_dump(mode="json")

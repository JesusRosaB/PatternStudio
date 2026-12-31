"""The four templates of ``GET /v2/templates`` (ids ``tpl_<key>``). Their ``partition_by`` is the
event key fields of the server, so that they fit its events topic as they are."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from patternstudio.ir.models import IR_VERSION, Rule


def _cmp(field: str, op: str, value: Any) -> dict[str, Any]:
    return {"kind": "cmp", "field": field, "op": op, "value": value}


def _window(kind: str, size_ms: int, field: str, agg: str, op: str, value: Any) -> dict[str, Any]:
    return {
        "kind": "window",
        "window": {"type": kind, "size_ms": size_ms},
        "field": field,
        "agg": agg,
        "op": op,
        "value": value,
    }


def _step(where: dict[str, Any]) -> dict[str, Any]:
    return {"event": {"kind": "event", "where": where}}


_TEMPLATES: dict[str, dict[str, Any]] = {
    "high_temperature": {
        "name": "Alta Temperatura",
        "description": "Detecta temperatura sostenida alta",
        "severity": "warning",
        "pattern": _window("sliding", 60_000, "temperature", "avg", ">", 75),
    },
    "rapid_spike": {
        "name": "Pico Rápido",
        "description": "Detecta incremento brusco",
        "severity": "critical",
        "pattern": _window("tumbling", 30_000, "value", "delta", ">", 50),
    },
    # the second step references the first by order_id. On Kafka the two streams meet only in a
    # shared events topic
    "order_payment_join": {
        "name": "Unión Pedido-Pago",
        "description": (
            "Une pedidos con pagos. En Kafka: topic compartido y la clave en partition_by"
        ),
        "severity": "info",
        "pattern": {
            "kind": "sequence",
            "within_ms": 60_000,
            "steps": [
                {"event": {"kind": "event", "stream": "order", "alias": "order"}},
                {
                    "event": {
                        "kind": "event",
                        "stream": "payment",
                        "alias": "payment",
                        "where": _cmp("order_id", "==", {"ref": "order.order_id"}),
                    }
                },
            ],
        },
    },
    "user_journey": {
        "name": "Viaje del Usuario",
        "description": "Secuencia de acciones",
        "severity": "info",
        "pattern": {
            "kind": "sequence",
            "within_ms": 300_000,
            "steps": [
                _step(_cmp("action", "==", "page_view")),
                _step(_cmp("action", "==", "add_to_cart")),
                _step(_cmp("action", "==", "checkout")),
            ],
        },
    },
}


def build_templates(key_fields: Sequence[str] = ()) -> dict[str, dict[str, Any]]:
    """The templates as the API returns rules, partitioned by ``key_fields``."""
    return {
        key: Rule.model_validate(
            {
                "ir_version": IR_VERSION,
                "id": f"tpl_{key}",
                **template,
                "partition_by": list(key_fields),
            }
        ).model_dump(mode="json")
        for key, template in _TEMPLATES.items()
    }

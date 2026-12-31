"""The OpenAPI document of the ``/v2`` API, committed as ``docs/api/openapi.json``.

FastAPI describes the success responses; this module adds what it cannot see: the bearer
scheme, the scope each route needs (``x-patternstudio-scope``, with 403), the unified error body
(``{"error": {"code", "message", "details"}}``) and the error statuses every route can answer.
The output depends on the routes only (no settings, clock or environment), so
``python scripts/export_openapi.py`` is reproducible and a test compares it.
"""

from __future__ import annotations

import json
from typing import Any

from fastapi import FastAPI
from fastapi.openapi.utils import get_openapi

from patternstudio.api.context import CONFIG_POSITION, RULES_POSITION, STALE
from patternstudio.api.scopes import ROUTE_SCOPES, UNLISTED
from patternstudio.ir.models import Rule

ERROR_REF = {"$ref": "#/components/schemas/ErrorResponse"}
ERROR_SCHEMAS: dict[str, Any] = {
    "ErrorBody": {
        "type": "object",
        "title": "ErrorBody",
        "required": ["code", "message", "details"],
        "properties": {
            "code": {"type": "string", "title": "Code", "description": "Stable machine code."},
            "message": {"type": "string", "title": "Message"},
            "details": {"title": "Details", "description": "Extra data, or null."},
        },
    },
    "ErrorResponse": {
        "type": "object",
        "title": "ErrorResponse",
        "required": ["error"],
        "properties": {"error": {"$ref": "#/components/schemas/ErrorBody"}},
    },
}
DESCRIPTIONS = {
    "400": "The body cannot be parsed (extreme nesting, huge integers, not UTF-8).",
    "401": "Missing or invalid bearer token.",
    "403": "The token lacks the scope of the route (x-patternstudio-scope); details.scope names "
    "it.",
    "404": "Not found.",
    "409": "Conflict with the current state.",
    "413": "Payload too large.",
    "422": "Validation error.",
    "429": "Rate limited or too busy; see Retry-After.",
    "500": "Internal server error.",
    "502": "The AI provider or the runtime failed.",
    "503": "Backend unavailable, busy for too long, shutting down, not caught up with the given "
    "position (not_caught_up), or unable to confirm its state (not_ready).",
}
# Statuses beyond the generic ones (401, 422 for inputs, 400 and 413 for bodies, 500), by route.
EXTRA: dict[tuple[str, str], tuple[str, ...]] = {
    ("post", "/v2/rules"): ("409", "502", "503"),
    ("put", "/v2/rules/{rule_id}"): ("404", "409", "502", "503"),
    ("get", "/v2/rules"): ("503",),
    ("get", "/v2/rules/{rule_id}"): ("404", "503"),
    ("delete", "/v2/rules/{rule_id}"): ("404", "502", "503"),
    ("post", "/v2/rules/{rule_id}/enable"): ("404", "409", "502", "503"),
    ("post", "/v2/rules/{rule_id}/disable"): ("404", "502", "503"),
    ("get", "/v2/rules/{rule_id}/explain"): ("404", "503"),
    ("get", "/v2/rules/{rule_id}/versions"): ("404", "503"),
    ("get", "/v2/rules/{rule_id}/versions/{version}"): ("404", "503"),
    ("post", "/v2/rules/{rule_id}/versions/{version}/restore"): ("404", "409", "502", "503"),
    ("post", "/v2/dry-run"): ("404", "429", "502"),
    ("get", "/v2/streams"): ("503",),
    ("put", "/v2/streams/{name}"): ("409", "503"),
    ("get", "/v2/streams/{name}"): ("404", "503"),
    ("delete", "/v2/streams/{name}"): ("404", "503"),
    ("post", "/v2/events"): ("503",),
    ("post", "/v2/events/{stream}"): ("503",),
    ("get", "/v2/alerts"): ("503",),
    ("get", "/v2/alerts/stream"): ("503",),
    ("post", "/v2/webhooks"): ("409", "429", "503"),
    ("get", "/v2/webhooks"): ("503",),
    ("get", "/v2/webhooks/{webhook_id}"): ("404", "503"),
    ("delete", "/v2/webhooks/{webhook_id}"): ("404", "503"),
    ("post", "/v2/ai-generate"): ("429", "502", "503"),
    ("get", "/v2/ready"): ("503",),
}
OPEN = {("get", "/v2/health"), ("get", "/v2/ready")}
CHANGES = {
    ("post", "/v2/rules"),
    ("put", "/v2/rules/{rule_id}"),
    ("delete", "/v2/rules/{rule_id}"),
    ("post", "/v2/rules/{rule_id}/enable"),
    ("post", "/v2/rules/{rule_id}/disable"),
    ("post", "/v2/rules/{rule_id}/versions/{version}/restore"),
    ("put", "/v2/streams/{name}"),
    ("delete", "/v2/streams/{name}"),
    ("post", "/v2/webhooks"),
    ("delete", "/v2/webhooks/{webhook_id}"),
}
_INTEGER = {"type": "integer"}
CHANGE_HEADERS = {
    CONFIG_POSITION: {
        "schema": _INTEGER,
        "description": "With a config topic: send it with later reads, on any instance, and the "
        "answer includes this change. Absent on a single server.",
    }
}
RULES_HEADERS = {
    RULES_POSITION: {
        "schema": _INTEGER,
        "description": "With a config topic, when the rules topic was written: the offset after "
        "the change, as rules_position in the other answers of rule changes.",
    }
}
STALE_HEADERS = {
    STALE: {
        "schema": _INTEGER,
        "description": "With a config topic: for how many seconds nobody has confirmed that this "
        "instance knows every change. Absent while it is confirmed.",
    }
}
BODY_METHODS = {"post", "put", "patch"}
RULE_REF = {"$ref": "#/components/schemas/Rule"}
RULE_BODY = (
    "A rule of format 3. A rule of format 2 (`ir_version: 2`, as 2.x wrote it) is taken too and "
    'upgraded; the answer then holds `"upgraded_from": 2`.'
)
RULE_BODIES = {
    ("post", "/v2/rules"),
    ("put", "/v2/rules/{rule_id}"),
    ("post", "/v2/rules/validate"),
}
"""Routes whose whole body is a rule; ``DryRunBody`` and ``ExplainBody`` hold one in ``rule``."""


def _rule_schemas() -> dict[str, Any]:
    """``Rule`` (format 3, R6) and the models it is made of, as components."""
    schema = Rule.model_json_schema(ref_template="#/components/schemas/{model}")
    found: dict[str, Any] = schema.pop("$defs", {})
    return found | {"Rule": schema}


def _document_rules(schema: dict[str, Any]) -> None:
    """The rule bodies, which the routes take as any JSON (so that a body of format 2, or one that
    is no rule, gets the answers of :func:`~patternstudio.api.schemas.parse_rule_body`)."""
    schemas = schema["components"]["schemas"]
    schemas.update(_rule_schemas())
    for method, path in RULE_BODIES:
        body = schema["paths"][path][method]["requestBody"]
        body["description"] = RULE_BODY
        body["content"]["application/json"]["schema"] = RULE_REF
    for name, required in (("DryRunBody", False), ("ExplainBody", True)):
        rule = RULE_REF if required else {"anyOf": [RULE_REF, {"type": "null"}]}
        schemas[name]["properties"]["rule"] = rule | {"description": RULE_BODY}


def _error(code: str, headers: dict[str, Any] | None = None) -> dict[str, Any]:
    out: dict[str, Any] = {
        "description": DESCRIPTIONS[code],
        "content": {"application/json": {"schema": ERROR_REF}},
    }
    if headers:
        out["headers"] = headers
    return out


def build_openapi(app: FastAPI) -> dict[str, Any]:
    schema = get_openapi(title=app.title, version=app.version, routes=app.routes)
    components = schema.setdefault("components", {})
    components.setdefault("securitySchemes", {})["bearerAuth"] = {
        "type": "http",
        "scheme": "bearer",
    }
    components.setdefault("schemas", {}).update(ERROR_SCHEMAS)
    for name in ("HTTPValidationError", "ValidationError"):
        components["schemas"].pop(name, None)  # the real 422 body is ErrorResponse
    _document_rules(schema)
    schema["security"] = [{"bearerAuth": []}]
    for path, item in schema["paths"].items():
        for method, op in item.items():
            codes: list[str] = ["500", *EXTRA.get((method, path), ())]
            if (method, path) not in OPEN:
                codes.append("401")
            else:
                op["security"] = []  # an open route
            key = (method.upper(), path)
            needed = ROUTE_SCOPES.get(key, UNLISTED)
            if needed is not None:
                codes.append("403")
                op["x-patternstudio-scope"] = needed
            if op.get("parameters") or op.get("requestBody"):
                codes.append("422")
            if method in BODY_METHODS and op.get("requestBody"):
                codes += ["400", "413"]
            responses = op["responses"]
            for code in sorted(set(codes)):
                responses[code] = _error(
                    code,
                    {
                        "WWW-Authenticate": {
                            "schema": {"type": "string"},
                            "description": "Always Bearer.",
                        }
                    }
                    if code == "401"
                    else None,
                )
            _document_headers(method, path, op)
            op["summary"] = op.get("summary") or op["operationId"]
    return schema


def _document_headers(method: str, path: str, op: dict[str, Any]) -> None:
    """The headers of design 6.4 in the answers of changes and of reads of the config."""
    found: dict[str, Any] = {}
    if (method, path) in CHANGES:
        found = CHANGE_HEADERS
        if (method, path) == ("delete", "/v2/rules/{rule_id}"):
            found = found | RULES_HEADERS
        codes = [code for code in op["responses"] if code.startswith("2")]
    elif any(p.get("name") == CONFIG_POSITION for p in op.get("parameters", [])):
        found = STALE_HEADERS
        codes = [code for code in op["responses"] if code[0] == "2" or code in ("404", "503")]
    else:
        return
    for code in codes:
        op["responses"][code]["headers"] = op["responses"][code].get("headers", {}) | found


def render_openapi(app: FastAPI) -> str:
    """Deterministic text of the document: sorted keys, 2-space indent, LF, final newline."""
    return json.dumps(build_openapi(app), indent=2, sort_keys=True, ensure_ascii=False) + "\n"

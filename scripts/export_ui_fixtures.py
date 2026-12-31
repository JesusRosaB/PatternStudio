"""Write the rules and the model description that the tests of the web console use.

Run ``python scripts/export_ui_fixtures.py`` after changing ``patternstudio/ir/models.py``, the
templates or the examples of the prompt, then commit the result; the test suite fails while the
committed files differ. ``--output DIR`` writes elsewhere.

``rules.json`` has rules as the API returns them, which together use everything the model can say.
``model.json`` has the fields, defaults and choices of the model, to compare with ``model.ts``.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Literal, get_args, get_origin

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from pydantic import BaseModel

from patternstudio.api.templates import build_templates
from patternstudio.ir import models
from patternstudio.ir.models import AGGREGATORS, Op, Rule
from patternstudio.ir.validate import WINDOW_OPS
from patternstudio.nl.prompt import EXAMPLES

Json = dict[str, Any]


def _cmp(field: str, op: str, value: Any = None) -> Json:
    return {"kind": "cmp", "field": field, "op": op, "value": value}


def _event(stream: str, where: Json | None = None, alias: str | None = None) -> Json:
    return {"kind": "event", "stream": stream, "where": where, "alias": alias}


def _window(agg: str, window: Json, **extra: Any) -> Json:
    base = {"kind": "window", "field": "amount", "agg": agg, "op": ">", "value": 10}
    return {**base, "window": window, **extra}


VALUES: dict[str, Any] = {
    "between": [-1.5, 30.0],
    "in": ["a", 2, None, True],
    "contains": 'quote " \\ <b>',
    "starts_with": "ñ",
    "ends_with": "",
    "regex": "^a+$",
    "exists": None,
}

CONDITIONS: Json = {
    "id": "conditions",
    "name": "Every operator",
    "pattern": _event(
        "orders",
        {
            "kind": "or",
            "items": [
                {"kind": "and", "items": [_cmp("f", op, VALUES.get(op, 1)) for op in get_args(Op)]},
                {"kind": "not", "item": {"kind": "not", "item": _cmp("ok", "==", True)}},
                {"kind": "and", "items": [_cmp("only", "==", "one")]},
            ],
        },
        alias="order",
    ),
}

NUMBERS: Json = {
    "id": "numbers",
    "name": "Numbers that JavaScript would write differently",
    "pattern": _event(
        "default",
        {
            "kind": "and",
            "items": [
                _cmp("id", "==", 12345678901234567890),
                _cmp("id", "in", [9007199254740993, 30.0, 1e-07, -0.0]),
                _cmp("payload", "==", {"id": 9007199254740993, "kind": "cmp", "items": [1.0]}),
            ],
        },
    ),
    "cooldown_ms": 9007199254740993,
}

SEQUENCE: Json = {
    "id": "sequence",
    "name": "Every kind of step",
    "description": "Repeated, optional and forbidden steps,\nwith references",
    "severity": "critical",
    "enabled": False,
    "tags": ["fraud", "demo"],
    "partition_by": ["user", "device.id"],
    "time_semantics": "event",
    "allowed_lateness_ms": 5000,
    "skip": "no_skip",
    "cooldown_ms": 60000,
    "pattern": {
        "kind": "sequence",
        "within_ms": 300000,
        "steps": [
            {"event": _event("auth", _cmp("status", "==", "failure"), "first")},
            {
                "event": _event("auth", _cmp("ip", "!=", {"ref": "first.ip"}), "more"),
                "contiguity": "strict",
                "quantifier": {
                    "min": 3,
                    "max": None,
                    "greedy": False,
                    "until": {"kind": "not", "item": _cmp("ip", "==", {"ref": "first.ip"})},
                    "max_run_events": 500,
                },
            },
            {"event": _event("auth", _cmp("status", "==", "mfa")), "mode": "not"},
            {
                "event": _event("auth"),
                "contiguity": "any",
                "quantifier": {"min": 0, "max": 1},
            },
            {"event": _event("auth"), "quantifier": {"min": 2, "max": 2}},
            {"event": _event("auth"), "quantifier": {"min": 2, "max": 5}},
            {"event": _event("auth"), "quantifier": {}},
            {"event": _event("audit"), "mode": "not"},
        ],
    },
}

GROUPS: Json = {
    "id": "groups",
    "name": "Groups in groups",
    "severity": "warning",
    "skip": "skip_to_next",
    "pattern": {
        "kind": "any_of",
        "items": [
            {
                "kind": "all_of",
                "within_ms": 90000,
                "items": [
                    _event("a"),
                    {"kind": "sequence", "steps": [{"event": _event("b")}, {"event": _event("c")}]},
                    _window(
                        "count",
                        {"type": "session", "gap_ms": 60000},
                        stream="d",
                        where=_cmp("x", "exists"),
                        emit="every_event",
                    ),
                ],
            },
            {"kind": "all_of", "items": [{"kind": "any_of", "items": [_event("e")]}]},
        ],
    },
}

WINDOWS: Json = {
    "id": "windows",
    "name": "Every aggregate",
    "pattern": {
        "kind": "any_of",
        "items": [
            _window(agg, {"type": ("tumbling", "sliding")[i % 2], "size_ms": 1500 * (i + 1)})
            for i, agg in enumerate(AGGREGATORS)
        ]
        + [
            _window("avg", {"type": "sliding", "size_ms": 1000}, op=op, value=VALUES.get(op, 30.0))
            for op in get_args(Op)
            if op in WINDOW_OPS  # a window compares a number (R10)
        ],
    },
}


def rules() -> Json:
    documents = [CONDITIONS, NUMBERS, SEQUENCE, GROUPS, WINDOWS]
    documents += [document for _, document in EXAMPLES]
    documents += build_templates(("sensor_id",)).values()
    dumped = [Rule.model_validate(d).model_dump(mode="json") for d in documents]
    out = {d["id"]: d for d in dumped}
    if len(out) != len(dumped):
        raise ValueError("two fixtures have the same id")
    return out


def _literals(annotation: Any) -> list[Any]:
    return list(get_args(annotation)) if get_origin(annotation) is Literal else []


def model() -> Json:
    fields: Json = {}
    choices: Json = {"WindowNode.agg": list(AGGREGATORS)}
    for name, cls in vars(models).items():
        if name.startswith("_") or not isinstance(cls, type) or not issubclass(cls, BaseModel):
            continue
        if cls.__module__ != models.__name__:
            continue
        fields[name] = {}
        for field, info in cls.model_fields.items():
            fields[name][field] = (
                {"required": True}
                if info.is_required()
                else {"default": info.get_default(call_default_factory=True)}
            )
            literals = _literals(info.annotation)
            extra = info.json_schema_extra
            if isinstance(extra, dict) and isinstance(extra.get("enum"), list):
                literals = list(extra["enum"])  # narrower than the type: WindowNode.op (R10)
            if len(literals) > 1:
                choices[f"{name}.{field}"] = literals
    return {"fields": fields, "choices": choices}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output", type=Path, default=ROOT / "ui" / "src" / "rule" / "fixtures", metavar="DIR"
    )
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    for name, content in (("rules.json", rules()), ("model.json", model())):
        with (args.output / name).open("w", encoding="utf-8", newline="\n") as f:
            f.write(json.dumps(content, ensure_ascii=False, indent=2, allow_nan=False) + "\n")
    print(f"wrote {args.output}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""Every message that a person can read exists in Spanish (``Accept-Language: es``)."""

from __future__ import annotations

import ast
import re
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

import patternstudio
from patternstudio.api.messages import MAX_CHARS, request_lang, translate
from patternstudio.api.messages_es import ES as ES_TEXTS
from patternstudio.api.schemas import trunc

from .fakes import Fake, mk, mk_ai, seq_rule, v2

ROOT = Path(patternstudio.__file__).parent
ES = {"Accept-Language": "es"}

# --------------------------------------------------------------------------- the catalogue
SOURCES = [
    *sorted((ROOT / "api").glob("*.py")),
    ROOT / "ir/validate.py",
    ROOT / "nl/generate.py",
    ROOT / "runtime/decode.py",
    ROOT / "runtime/webhook_http.py",
]
# commands, settings, the server itself and its log: nobody reads these through the API
NOT_API = {
    "__main__.py", "settings.py", "server.py", "openapi.py", "metrics.py", "store.py",
    "config_reader.py", "webhook_delivery.py", "config_transfer.py", "tls.py", "upgrade_check.py",
}  # fmt: skip
RAISED = {
    "ApiError", "RuleValidationError", "DecodeError", "RuleRejected",
    "_reject", "reject", "_NonFinite",
}  # fmt: skip
WHOLE = {"event 7", "code 7"}
NAMES = {"reason", "problem", "message"}


def _texts(node: ast.AST | None) -> Iterator[str]:
    """The texts that an expression can give, with 7 in the place of each value."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        yield node.value
    elif isinstance(node, ast.JoinedStr):
        yield "".join(str(v.value) if isinstance(v, ast.Constant) else "7" for v in node.values)
    elif isinstance(node, ast.IfExp):
        yield from _texts(node.body)
        yield from _texts(node.orelse)
    elif isinstance(node, (ast.List, ast.Tuple)):
        for item in node.elts:
            yield from _texts(item)


def _messages(path: Path) -> Iterator[str]:
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
            url = node.func.id == "ValueError" and path.name in ("ssrf.py", "webhook_http.py")
            if node.func.id in RAISED or url:
                for arg in node.args:
                    yield from _texts(arg)
        elif isinstance(node, ast.Assign):
            names = {getattr(t, "id", getattr(t, "attr", "")) for t in node.targets}
            if names & NAMES:
                yield from _texts(node.value)
        elif isinstance(node, ast.Dict):
            for key, value in zip(node.keys, node.values, strict=True):
                if isinstance(key, ast.Constant) and key.value in NAMES:
                    yield from _texts(value)
        elif isinstance(node, ast.Return):
            yield from _texts(node.value)
        elif isinstance(node, ast.Call) and getattr(node.func, "attr", "") == "append":
            for arg in node.args:
                yield from _texts(arg)


def _known() -> list[str]:
    found = {
        re.sub(r"^(7|pattern): ", "", text)  # the place, which is not translated
        for path in SOURCES
        if path.name not in NOT_API
        for text in _messages(path)
    }
    # "event 7": the 7 is a message of its own. The one with line breaks is for the model.
    return sorted(m for m in found if re.search(r"\w \w", m) and "\n" not in m and m not in WHOLE)


def test_every_message_of_the_api_has_a_translation() -> None:
    known = _known()
    assert len(known) > 80
    assert [m for m in known if translate(m, "es") == m] == []


@pytest.mark.parametrize(
    ("message", "expected"),
    [
        (
            "'between' in a sequence step needs a list of two numbers",
            "«Está entre» necesita dos números, en un paso de la secuencia.",
        ),
        ("duplicate alias: 'a (b)'", "Dos eventos tienen el mismo nombre: 'a (b)'."),
        ("Input should be greater than or equal to 1", "Debe ser mayor o igual que 1."),
        ("Input should be less than or equal to 1000", "Debe ser menor o igual que 1000."),
        ("Input should be greater than 0", "Debe ser mayor que 0."),
        ("Input should be less than 5", "Debe ser menor que 5."),
        (
            "a rule may have at most 64 regex conditions, this one has 65",
            "Una regla puede tener como mucho 64 expresiones regulares, y esta tiene 65.",
        ),
        (
            (
                "regex in a window is not supported: pattern too large: RE2 needs more than "
                "1024 KiB for it"
            ),
            (
                "Esta expresión regular no se admite, en una ventana: la expresión es demasiado "
                "grande: RE2 necesita más de 1024 KiB para ella."
            ),
        ),
        (
            "regex in a sequence step is not supported: a lookahead at position 1",
            (
                "Esta expresión regular no se admite, en un paso de la secuencia: una comprobación "
                "hacia delante en la posición 1."
            ),
        ),
        (
            "regex in a window is not supported: invalid regex: missing ): (",
            (
                "Esta expresión regular no se admite, en una ventana: la expresión no es válida: "
                "missing ): (."
            ),
        ),
        ("Input should be 'a', 'b' or 'c'", "Debe ser 'a', 'b' o 'c'."),
        ("something new", "something new"),
    ],
)
def test_translate(message: str, expected: str) -> None:
    assert translate(message, "es") == expected
    assert translate(message, "en") == message


def test_a_very_long_text_is_left_as_it_is() -> None:
    """The time to match the templates grows faster than the length."""
    text = "duplicate alias: " + "x" * MAX_CHARS
    assert translate(text, "es") == text
    assert max(map(len, ES_TEXTS)) * 2 < MAX_CHARS


def test_a_message_that_was_cut_is_translated_too() -> None:
    ref = "payment.reference_of_the_original_order"
    message = trunc(
        f"reference {ref!r} in an event pattern outside a sequence: Refs are only allowed inside "
        "a sequence, to an alias bound by an earlier step"
    )
    assert message.endswith("...")
    out = translate(message, "es")
    assert ref in out and "secuencia" in out and "sequence" not in out


@pytest.mark.parametrize(
    ("header", "lang"),
    [
        (None, "en"),
        ("", "en"),
        ("es", "es"),
        ("es-ES,es;q=0.9,en;q=0.8", "es"),
        ("en-US,en;q=0.9,es;q=0.8", "en"),
        ("en;q=0.5, ES-mx", "es"),
        ("fr,es;q=0.5", "es"),
        ("es;q=0", "en"),
        ("es;q=x", "en"),
        ("*", "en"),
        ("est", "en"),
    ],
)
def test_language_of_a_request(header: str | None, lang: str) -> None:
    assert request_lang(header) == lang


# --------------------------------------------------------------------------- the routes
def _between(value: Any) -> dict[str, Any]:
    where = {"kind": "cmp", "field": "t", "op": "between", "value": value}
    return v2("b", pattern={"kind": "event", "where": where})


def test_validate_in_spanish() -> None:
    c, _ = mk()
    body = _between([1])
    assert "needs a list" in c.post("/v2/rules/validate", json=body).json()["errors"][0]["message"]
    r = c.post("/v2/rules/validate", json=body, headers=ES).json()["errors"][0]
    assert "necesita dos números" in r["message"]
    missing = c.post("/v2/rules/validate", json={"ir_version": 3, "id": "x"}, headers=ES).json()
    assert {e["message"] for e in missing["errors"]} == {"Falta este campo."}


def test_warnings_in_spanish() -> None:
    c, _ = mk()
    c.put("/v2/streams/default", json={"fields": {"a": "number"}})
    body = {**v2("w"), "time_semantics": "event"}
    english = c.post("/v2/rules/validate", json=body).json()["warnings"]
    spanish = c.post("/v2/rules/validate", json=body, headers=ES).json()["warnings"]
    assert len(english) == len(spanish) == 2
    assert not set(english) & set(spanish)
    assert any("'t'" in w and "'default'" in w for w in spanish)


def test_errors_in_spanish() -> None:
    c, _ = mk()
    e = c.get("/v2/rules/nope", headers=ES).json()["error"]
    assert (e["code"], e["message"]) == ("rule_not_found", "No existe esa regla.")
    bad = c.post("/v2/rules", json=_between([2, 1]), headers=ES).json()["error"]
    assert bad["message"] == "La regla no es válida."
    assert "el menor va primero" in bad["details"][0]["message"]
    url = {"url": "ftp://example.com"}
    hook = c.post("/v2/webhooks", json=url, headers=ES).json()["error"]
    assert "http" in hook["message"] and "must" not in hook["message"]


def test_rejected_events_in_spanish() -> None:
    c, _ = mk()
    events = {"events": [1, {"timestamp": "x"}]}
    out = c.post("/v2/events", json=events, headers=ES).json()["rejected"]
    assert [r["reason"] for r in out] == [
        "El evento debe ser un objeto JSON.",
        "'timestamp' debe ser un número, y es str.",
    ]
    dry = c.post("/v2/dry-run", json={"rule": seq_rule(), **events}, headers=ES).json()
    assert dry["event_errors"] == out


def test_reasons_of_the_assistant_in_spanish() -> None:
    c, _ = mk_ai(Fake("no json here"), ai_max_attempts=1)
    out = c.post("/v2/ai-generate", json={"text": "hola"}, headers=ES).json()
    assert out["errors"] == ["La respuesta no tiene ningún objeto JSON."]
    bad = '{"ir_version": 3, "pattern": {"kind": "sequence", "steps": []}}'
    c, _ = mk_ai(Fake(bad), ai_max_attempts=1)
    out = c.post("/v2/ai-generate", json={"text": "hola"}, headers=ES).json()
    assert out["errors"] == ["pattern.steps: La secuencia no tiene pasos."]

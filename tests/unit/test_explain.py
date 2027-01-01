"""Deterministic explanation of IR rules (en, es)."""

from __future__ import annotations

import typing
from typing import Any

import pytest

from patternstudio.explain import (
    LANGS,
    MAX_LINE,
    MAX_STEPS,
    MAX_TEXT,
    NODE_TEMPLATES,
    PHRASES,
    PREDICATE_TEMPLATES,
    Explanation,
    explain,
)
from patternstudio.ir.models import AGGREGATORS, Op, PatternNode, Predicate, Rule
from tests.rules import paper_rules

from . import explain_fixtures as fx
from .explain_fixtures import rule


def _kinds(union: Any) -> list[str]:
    members = typing.get_args(typing.get_args(union)[0])
    return [m.model_fields["kind"].default for m in members]


# ---------------------------------------------------------------- registry
@pytest.mark.parametrize("lang", LANGS)
def test_explain_covers_every_pattern_node_kind_in_both_languages(lang: str) -> None:
    kinds = _kinds(PatternNode)
    assert set(kinds) == {"event", "sequence", "window", "all_of", "any_of"}
    for kind in kinds:
        assert lang in NODE_TEMPLATES.get(kind, {}), f"no {lang} template for node {kind}"


@pytest.mark.parametrize("lang", LANGS)
def test_explain_covers_every_predicate_kind_in_both_languages(lang: str) -> None:
    kinds = _kinds(Predicate)
    assert set(kinds) == {"cmp", "and", "or", "not"}
    for kind in kinds:
        assert lang in PREDICATE_TEMPLATES.get(kind, {}), f"no {lang} template for predicate {kind}"


def test_phrase_tables_have_the_same_keys_in_both_languages() -> None:
    assert PHRASES["en"].keys() == PHRASES["es"].keys()


@pytest.mark.parametrize("lang", LANGS)
def test_every_op_and_aggregator_has_a_phrase(lang: str) -> None:
    for op in typing.get_args(Op):
        assert "op:" + op in PHRASES[lang], op
    for agg in AGGREGATORS:
        assert "agg:" + agg in PHRASES[lang], agg


# ---------------------------------------------------------------- goldens
GOLDENS: dict[tuple[str, str], tuple[str, tuple[str, ...], tuple[str, ...]]] = {
    ("login_then_success", "en"): (
        'Raises a critical alert when this sequence occurs: 3 or more events from stream `auth` where `status` is equal to "failure", followed by an event from stream `auth` where `status` is equal to "success", with no event from stream `auth` where `status` is equal to "mfa" in between, within 5 minutes, separately for each `user`.',
        (
            'Step 1: 3 or more events from stream `auth` where `status` is equal to "failure"; at most 1000 kept (max_run_events); each repetition may be separated from the previous one by other events.',
            'Step 2: absence of an event from stream `auth` where `status` is equal to "mfa", between the last matched step and the next one.',
            'Step 3: an event from stream `auth` where `status` is equal to "success", after the last matched step (other events may occur in between).',
            "The whole sequence must complete within 5 minutes.",
        ),
        (
            "Events are grouped by `user`; each group is evaluated independently.",
            "Time is event time (the timestamp carried by each event).",
            "Events up to 5 seconds late are still accepted.",
            "After a match, overlapping matches are skipped.",
            "After raising an alert, the rule stays silent for 1 minute for the same partition.",
            "An open sequence at its bounds keeps up to 1001 events: about 1.0 MB per key, with events of 1 KB. One more event in a repeating step drops the sequence: an overflow.",
        ),
    ),
    ("login_then_success", "es"): (
        'Genera una alerta crítica cuando ocurre esta secuencia: 3 o más eventos del stream `auth` donde `status` es igual a "failure", y a continuación un evento del stream `auth` donde `status` es igual a "success", sin ningún evento del stream `auth` donde `status` es igual a "mfa" entre medias, en un plazo de 5 minutos, por separado para cada `user`.',
        (
            'Paso 1: 3 o más eventos del stream `auth` donde `status` es igual a "failure"; como mucho 1000 (max_run_events); cada repetición puede estar separada de la anterior por otros eventos.',
            'Paso 2: ausencia de un evento del stream `auth` donde `status` es igual a "mfa", entre el último paso emparejado y el siguiente.',
            'Paso 3: un evento del stream `auth` donde `status` es igual a "success", tras el último paso emparejado (pueden ocurrir otros eventos entre medias).',
            "Toda la secuencia debe completarse en un plazo de 5 minutos.",
        ),
        (
            "Los eventos se agrupan por `user`; cada grupo se evalúa de forma independiente.",
            "El tiempo es el del evento (la marca de tiempo que trae cada evento).",
            "Se aceptan eventos con hasta 5 segundos de retraso.",
            "Tras una coincidencia, se omiten las coincidencias solapadas.",
            "Tras generar una alerta, la regla permanece en silencio durante 1 minuto para la misma partición.",
            "Una secuencia abierta en sus límites guarda hasta 1001 eventos: unos 1,0 MB por clave, con eventos de 1 KB. Un evento más en un paso que se repite descarta la secuencia: un desbordamiento.",
        ),
    ),
    ("rising_temperature", "en"): (
        "Raises a warning alert when this sequence occurs: an event from stream `sensor` (alias `a`), followed by an event from stream `sensor` (alias `b`) where `temp` is greater than the `temp` of `a`, followed by an event from stream `sensor` (alias `c`) where `temp` is greater than the `temp` of `b`, followed by an event from stream `sensor` where `pressure` is greater than 2, within 1 minute, separately for each `device`.",
        (
            "Step 1: an event from stream `sensor` (alias `a`).",
            "Step 2: an event from stream `sensor` (alias `b`) where `temp` is greater than the `temp` of `a`, after the last matched step (other events may occur in between).",
            "Step 3: an event from stream `sensor` (alias `c`) where `temp` is greater than the `temp` of `b`, immediately after the last matched step with no other events in between.",
            "Step 4: an event from stream `sensor` where `pressure` is greater than 2, after the last matched step (other events may occur in between).",
            "The whole sequence must complete within 1 minute.",
        ),
        (
            "Events are grouped by `device`; each group is evaluated independently.",
            "Time is processing time (when each event is processed).",
            "After a match, overlapping matches are still reported (no matches are omitted).",
        ),
    ),
    ("rising_temperature", "es"): (
        "Genera una alerta de advertencia cuando ocurre esta secuencia: un evento del stream `sensor` (alias `a`), y a continuación un evento del stream `sensor` (alias `b`) donde `temp` es mayor que `temp` de `a`, y a continuación un evento del stream `sensor` (alias `c`) donde `temp` es mayor que `temp` de `b`, y a continuación un evento del stream `sensor` donde `pressure` es mayor que 2, en un plazo de 1 minuto, por separado para cada `device`.",
        (
            "Paso 1: un evento del stream `sensor` (alias `a`).",
            "Paso 2: un evento del stream `sensor` (alias `b`) donde `temp` es mayor que `temp` de `a`, tras el último paso emparejado (pueden ocurrir otros eventos entre medias).",
            "Paso 3: un evento del stream `sensor` (alias `c`) donde `temp` es mayor que `temp` de `b`, inmediatamente tras el último paso emparejado y sin otros eventos entre medias.",
            "Paso 4: un evento del stream `sensor` donde `pressure` es mayor que 2, tras el último paso emparejado (pueden ocurrir otros eventos entre medias).",
            "Toda la secuencia debe completarse en un plazo de 1 minuto.",
        ),
        (
            "Los eventos se agrupan por `device`; cada grupo se evalúa de forma independiente.",
            "El tiempo es el de procesamiento (cuando se procesa cada evento).",
            "Tras una coincidencia, también se notifican las coincidencias solapadas (no se omite ninguna).",
        ),
    ),
    ("missing_payment", "en"): (
        'Raises a warning alert when this sequence occurs: an event from stream `orders` (alias `o`) where `type` is equal to "order_created", with no event from stream `orders` where `type` is equal to "payment" and `order_id` is equal to the `order_id` of `o` afterwards, within 10 minutes.',
        (
            'Step 1: an event from stream `orders` (alias `o`) where `type` is equal to "order_created".',
            'Step 2: absence of an event from stream `orders` where `type` is equal to "payment" and `order_id` is equal to the `order_id` of `o`, after the last matched step, within 10 minutes of the start of the sequence (the first step).',
            "The whole sequence must complete within 10 minutes.",
        ),
        (
            "Time is processing time (when each event is processed).",
            "After a match, overlapping matches are still reported (no matches are omitted).",
        ),
    ),
    ("missing_payment", "es"): (
        'Genera una alerta de advertencia cuando ocurre esta secuencia: un evento del stream `orders` (alias `o`) donde `type` es igual a "order_created", sin ningún evento del stream `orders` donde `type` es igual a "payment" y `order_id` es igual a `order_id` de `o` después, en un plazo de 10 minutos.',
        (
            'Paso 1: un evento del stream `orders` (alias `o`) donde `type` es igual a "order_created".',
            'Paso 2: ausencia de un evento del stream `orders` donde `type` es igual a "payment" y `order_id` es igual a `order_id` de `o`, tras el último paso emparejado, en un plazo de 10 minutos desde el inicio de la secuencia (el primer paso).',
            "Toda la secuencia debe completarse en un plazo de 10 minutos.",
        ),
        (
            "El tiempo es el de procesamiento (cuando se procesa cada evento).",
            "Tras una coincidencia, también se notifican las coincidencias solapadas (no se omite ninguna).",
        ),
    ),
    ("busy_customer", "en"): (
        "Raises an info alert when the average of `amount` over tumbling windows of 1 hour of stream `orders` is greater than 3, separately for each `customer`.",
        (
            "Window: stream `orders`, grouped in tumbling windows of 1 hour.",
            "Condition: the average of `amount` is greater than 3.",
        ),
        (
            "Events are grouped by `customer`; each group is evaluated independently.",
            "The condition is evaluated on every incoming event of the stream, and an alert is raised each time it holds (not only once when the window closes).",
            "Time is processing time (when each event is processed).",
        ),
    ),
    ("busy_customer", "es"): (
        "Genera una alerta informativa cuando la media de `amount` en ventanas fijas (tumbling) de 1 hora del stream `orders` es mayor que 3, por separado para cada `customer`.",
        (
            "Ventana: stream `orders`, agrupado en ventanas fijas (tumbling) de 1 hora.",
            "Condición: la media de `amount` es mayor que 3.",
        ),
        (
            "Los eventos se agrupan por `customer`; cada grupo se evalúa de forma independiente.",
            "La condición se evalúa con cada evento entrante del stream y se genera una alerta cada vez que se cumple (no una sola vez al cerrarse la ventana).",
            "El tiempo es el de procesamiento (cuando se procesa cada evento).",
        ),
    ),
    ("correlation", "en"): (
        'Raises an info alert when any of these occurs: (all of these occur, in any order, within 1 minute 30 seconds: (an event from stream `a` where `x` exists is received); (an event from stream `b` where `y` is one of ["p", "q"] is received)); (an event from stream `c` is received).',
        (
            "Any one of the following triggers the alert:",
            "- Pattern 1:",
            "  All of the following must occur, in any order, within 1 minute 30 seconds:",
            "  - Pattern 1:",
            "    Event: an event from stream `a` where `x` exists.",
            "  - Pattern 2:",
            '    Event: an event from stream `b` where `y` is one of ["p", "q"].',
            "- Pattern 2:",
            "  Event: an event from stream `c`.",
        ),
        ("Time is processing time (when each event is processed).",),
    ),
    ("correlation", "es"): (
        'Genera una alerta informativa cuando ocurre cualquiera de estos: (ocurren todos estos, en cualquier orden, en un plazo de 1 minuto y 30 segundos: (se recibe un evento del stream `a` donde `x` existe); (se recibe un evento del stream `b` donde `y` es uno de ["p", "q"])); (se recibe un evento del stream `c`).',
        (
            "Cualquiera de los siguientes activa la alerta:",
            "- Patrón 1:",
            "  Deben ocurrir todos los siguientes, en cualquier orden, en un plazo de 1 minuto y 30 segundos:",
            "  - Patrón 1:",
            "    Evento: un evento del stream `a` donde `x` existe.",
            "  - Patrón 2:",
            '    Evento: un evento del stream `b` donde `y` es uno de ["p", "q"].',
            "- Patrón 2:",
            "  Evento: un evento del stream `c`.",
        ),
        ("El tiempo es el de procesamiento (cuando se procesa cada evento).",),
    ),
}


RULES = {
    "login_then_success": fx.login_then_success,
    "rising_temperature": fx.rising_temperature,
    "missing_payment": fx.missing_payment,
    "busy_customer": fx.busy_customer,
    "correlation": fx.correlation,
}


@pytest.mark.parametrize("lang", LANGS)
@pytest.mark.parametrize("name", list(RULES))
def test_golden_explanations(name: str, lang: str) -> None:
    summary, steps, notes = GOLDENS[(name, lang)]
    got = explain(RULES[name](), lang)  # type: ignore[arg-type]
    assert got == Explanation(summary=summary, steps=steps, notes=notes)


# ---------------------------------------------------------------- purity
@pytest.mark.parametrize("lang", LANGS)
def test_explain_is_deterministic_and_pure(lang: str) -> None:
    for make in RULES.values():
        r = make()
        before = r.model_dump_json()
        first = explain(r, lang)  # type: ignore[arg-type]
        assert explain(r, lang) == first  # type: ignore[arg-type]
        assert r.model_dump_json() == before


def test_explanation_is_frozen_and_default_lang_is_english() -> None:
    e = explain(fx.busy_customer())
    assert e == explain(fx.busy_customer(), "en")
    with pytest.raises(AttributeError):
        e.summary = "x"  # type: ignore[misc]


def test_unsupported_lang_raises_value_error() -> None:
    with pytest.raises(ValueError):
        explain(fx.busy_customer(), "fr")  # type: ignore[arg-type]


CORPUS = [Rule.model_validate(r) for r in paper_rules()]


@pytest.mark.parametrize("lang", LANGS)
def test_explain_never_raises_on_valid_rules(lang: str) -> None:
    assert len(CORPUS) == 250
    for raw in CORPUS:
        e = explain(raw, lang)  # type: ignore[arg-type]
        assert e.summary.endswith(".")
        assert e.steps
        assert all("\n" not in s and len(s) <= MAX_LINE for s in (*e.steps, *e.notes))


# ---------------------------------------------------------------- vocabulary
def _cmp(field: str, op: str, value: Any = None) -> dict[str, Any]:
    return {"kind": "cmp", "field": field, "op": op, "value": value}


def _steps_of(pred: dict[str, Any], lang: str = "en") -> str:
    r = rule({"kind": "event", "stream": "s", "where": pred})
    return explain(r, lang).steps[0]  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("pred", "en", "es"),
    [
        (_cmp("t", ">", 5), "`t` is greater than 5", "`t` es mayor que 5"),
        (_cmp("t", "<", 5), "`t` is less than 5", "`t` es menor que 5"),
        (_cmp("t", ">=", 5), "`t` is at least 5", "`t` es mayor o igual que 5"),
        (_cmp("t", "<=", 5), "`t` is at most 5", "`t` es menor o igual que 5"),
        (_cmp("t", "==", "x"), '`t` is equal to "x"', '`t` es igual a "x"'),
        (_cmp("t", "!=", True), "`t` is not equal to true", "`t` es distinto de verdadero"),
        (_cmp("t", "between", [1, 9]), "`t` is between 1 and 9", "`t` está entre 1 y 9"),
        (_cmp("t", "in", ["a", "b"]), '`t` is one of ["a", "b"]', '`t` es uno de ["a", "b"]'),
        (_cmp("t", "contains", "ab"), '`t` contains "ab"', '`t` contiene "ab"'),
        (_cmp("t", "starts_with", "ab"), '`t` starts with "ab"', '`t` empieza por "ab"'),
        (_cmp("t", "ends_with", "ab"), '`t` ends with "ab"', '`t` termina en "ab"'),
        (
            _cmp("t", "regex", "^a+$"),
            '`t` matches the regular expression "^a+$"',
            '`t` coincide con la expresión regular "^a+$"',
        ),
        (_cmp("t", "exists"), "`t` exists", "`t` existe"),
        (
            {"kind": "not", "item": _cmp("t", "exists")},
            "it is not true that `t` exists",
            "no ocurre lo siguiente: `t` existe",
        ),
        (
            {
                "kind": "or",
                "items": [
                    _cmp("t", "exists"),
                    {"kind": "and", "items": [_cmp("u", ">", 1), _cmp("v", "<", 2)]},
                ],
            },
            "`t` exists or (`u` is greater than 1 and `v` is less than 2)",
            "`t` existe o (`u` es mayor que 1 y `v` es menor que 2)",
        ),
    ],
)
def test_predicate_phrases(pred: dict[str, Any], en: str, es: str) -> None:
    assert _steps_of(pred, "en") == f"Event: an event from stream `s` where {en}."
    assert _steps_of(pred, "es") == f"Evento: un evento del stream `s` donde {es}."


def _seq(steps: list[dict[str, Any]], **kw: Any) -> Rule:
    return rule({"kind": "sequence", "steps": steps, **kw})


def _st(**kw: Any) -> dict[str, Any]:
    return {"event": {"kind": "event", "stream": "s"}, **kw}


@pytest.mark.parametrize(
    ("quant", "en", "es"),
    [
        (None, "an event", "un evento"),
        ({"min": 1, "max": 1}, "an event", "un evento"),
        ({"min": 3, "max": 3}, "exactly 3 events", "exactamente 3 eventos"),
        ({"min": 2, "max": None}, "2 or more events", "2 o más eventos"),
        ({"min": 0, "max": None}, "0 or more events", "0 o más eventos"),
        ({"min": 2, "max": 5}, "between 2 and 5 events", "entre 2 y 5 eventos"),
    ],
)
def test_quantifier_counts(quant: dict[str, Any] | None, en: str, es: str) -> None:
    step = _st() if quant is None else _st(quantifier=quant)
    loop = quant is not None and quant["max"] != 1
    en_loop = (
        "; each repetition may be separated from the previous one by other events" if loop else ""
    )
    es_loop = (
        "; cada repetición puede estar separada de la anterior por otros eventos" if loop else ""
    )
    if quant is not None and quant["max"] is None:  # the bound of the run first (R26)
        en_loop = "; at most 1000 kept (max_run_events)" + en_loop
        es_loop = "; como mucho 1000 (max_run_events)" + es_loop
    assert explain(_seq([step, _st()]), "en").steps[0] == f"Step 1: {en} from stream `s`{en_loop}."
    assert explain(_seq([step, _st()]), "es").steps[0] == f"Paso 1: {es} del stream `s`{es_loop}."


@pytest.mark.parametrize(
    ("contiguity", "en", "es"),
    [
        ("strict", "immediately after the last matched step", "inmediatamente tras el último paso"),
        ("relaxed", "(other events may occur in between)", "(pueden ocurrir otros eventos"),
        ("any", "every possible combination", "todas las combinaciones posibles"),
    ],
)
def test_contiguity(contiguity: str, en: str, es: str) -> None:
    r = _seq([_st(), _st(contiguity=contiguity)])
    assert en in explain(r, "en").steps[1]
    assert es in explain(r, "es").steps[1]


def test_not_step_positions() -> None:
    mid = explain(_seq([_st(), _st(mode="not"), _st()]), "en").steps[1]
    assert mid.endswith("between the last matched step and the next one.")
    trailing = explain(_seq([_st(), _st(mode="not")], within_ms=1000), "en").steps[1]
    assert trailing.endswith(
        "after the last matched step, within 1 second of the start of the sequence (the first step)."
    )


@pytest.mark.parametrize(
    ("wtype", "kw", "en", "es"),
    [
        ("tumbling", {"size_ms": 60_000}, "tumbling windows of 1 minute", "ventanas fijas"),
        ("sliding", {"size_ms": 2000}, "sliding windows of 2 seconds", "ventanas deslizantes"),
        ("session", {"gap_ms": 30_000}, "session windows with a gap of 30 seconds", "sesión"),
    ],
)
def test_window_types(wtype: str, kw: dict[str, Any], en: str, es: str) -> None:
    r = rule(
        {
            "kind": "window",
            "window": {"type": wtype, **kw},
            "field": "v",
            "agg": "p95",
            "op": "between",
            "value": [1, 2],
        }
    )
    assert en in explain(r, "en").steps[0]
    assert es in explain(r, "es").steps[0]
    assert explain(r, "en").steps[1] == (
        "Condition: the 95th percentile of `v` is between 1 and 2."
    )
    assert explain(r, "es").steps[1] == ("Condición: el percentil 95 de `v` está entre 1 y 2.")


@pytest.mark.parametrize(
    ("ms", "en", "es"),
    [
        (90_000, "1 minute 30 seconds", "1 minuto y 30 segundos"),
        (1000, "1 second", "1 segundo"),
        (500, "500 milliseconds", "500 milisegundos"),
        (3_661_000, "1 hour 1 minute 1 second", "1 hora, 1 minuto y 1 segundo"),
        (2 * 86_400_000, "2 days", "2 días"),
    ],
)
def test_duration_humanised(ms: int, en: str, es: str) -> None:
    r = _seq([_st(), _st()], within_ms=ms)
    assert explain(r, "en").steps[-1] == f"The whole sequence must complete within {en}."
    assert explain(r, "es").steps[-1] == (
        f"Toda la secuencia debe completarse en un plazo de {es}."
    )


def test_notes_cover_time_skip_cooldown_partition() -> None:
    r = _seq(
        [_st(), _st()],
        within_ms=1000,
    )
    notes = explain(r, "en").notes
    assert notes == (
        "Time is processing time (when each event is processed).",
        "After a match, overlapping matches are skipped.",
    )
    r2 = rule(
        {"kind": "event"},
        partition_by=["a", "b", "c"],
        time_semantics="event",
        cooldown_ms=2000,
    )
    e = explain(r2, "en")
    assert e.summary == (
        "Raises an info alert when an event from stream `default` is received, "
        "separately for each combination of `a`, `b` and `c`."
    )
    assert e.notes == (
        "Events are grouped by `a`, `b` and `c`; each group is evaluated independently.",
        "Time is event time (the timestamp carried by each event).",
        "Late events are not accepted.",
        "After raising an alert, the rule stays silent for 2 seconds for the same partition.",
    )
    r3 = rule({"kind": "sequence", "steps": [_st(), _st()]}, skip="skip_to_next")
    assert explain(r3, "es").notes[-1] == (
        "Solo se notifica una coincidencia por cada evento inicial."
    )


# ---------------------------------------------------------------- hostile text
def test_user_strings_cannot_inject_line_breaks_and_are_clipped() -> None:
    evil = "a\nb\r\nc\u2028d\u0085e\x00f" + "z" * 500
    r = rule(
        {
            "kind": "sequence",
            "steps": [
                {
                    "event": {
                        "kind": "event",
                        "stream": evil,
                        "alias": evil,
                        "where": _cmp(evil, "==", evil),
                    }
                },
                _st(),
            ],
        },
        partition_by=[evil],
        name=evil,
    )
    for lang in LANGS:
        e = explain(r, lang)  # type: ignore[arg-type]
        for text in (e.summary, *e.steps, *e.notes):
            assert not any(c in text for c in "\n\r\u2028\u2029\u0085\x00")
        assert "a b  c d e f" in e.steps[0]
        # each embedded copy is bounded
        assert "z" * MAX_TEXT not in e.steps[0]
        assert len(e.steps[0]) <= MAX_LINE


def test_steps_are_capped_with_a_more_marker() -> None:
    r = _seq([_st() for _ in range(80)])
    e = explain(r, "en")
    assert len(e.steps) == MAX_STEPS
    assert e.steps[-1] == f"... {80 - (MAX_STEPS - 1)} more"
    assert explain(r, "es").steps[-1].endswith(" más")


def test_long_lists_and_values_are_bounded() -> None:
    r = rule({"kind": "event", "where": _cmp("t", "in", [f"value-{i}" * 5 for i in range(500)])})
    assert len(explain(r, "en").steps[0]) <= MAX_LINE


def test_ref_values_name_the_alias_and_field() -> None:
    r = _seq(
        [
            {"event": {"kind": "event", "alias": "a"}},
            {"event": {"kind": "event", "where": _cmp("t", "<", {"ref": "a.temp"})}},
        ]
    )
    assert "`t` is less than the `temp` of `a`" in explain(r, "en").steps[1]
    assert "`t` es menor que `temp` de `a`" in explain(r, "es").steps[1]


def test_notes_name_the_skip_strategy_of_a_nested_sequence() -> None:
    seq = {"kind": "sequence", "steps": [{"event": {"kind": "event"}}]}
    nested = {"kind": "any_of", "items": [{"kind": "event"}, seq]}
    note = "After a match, overlapping matches are still reported (no matches are omitted)."
    assert note in explain(rule(nested, skip="no_skip")).notes
    assert note not in explain(rule({"kind": "event"}, skip="no_skip")).notes


@pytest.mark.parametrize("agg", AGGREGATORS)
def test_notes_say_that_counts_only_see_numeric_values(agg: str) -> None:
    window = {
        "kind": "window",
        "window": {"type": "tumbling", "size_ms": 1000},
        "field": "user",
        "agg": agg,
        "op": ">=",
        "value": 2,
    }
    parsed = rule(window)
    counts = agg in ("count", "distinct_count")
    en = "Only events whose `user` is a number are counted; text values are ignored."
    es = "Solo se cuentan los eventos cuyo `user` es un número; los valores de texto se ignoran."
    assert (en in explain(parsed).notes) is counts
    assert (es in explain(parsed, "es").notes) is counts

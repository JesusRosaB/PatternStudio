"""Hand-checked goldens: the explanation must say what the engine does (see engine/sequence.py)."""

from __future__ import annotations

from typing import Any

import pytest

from patternstudio.explain import MAX_LINE, MAX_SUMMARY, explain
from patternstudio.ir.models import Rule

from . import explain_fixtures as fx
from .explain_fixtures import rule


def _cmp(field: str, op: str, value: Any = None) -> dict[str, Any]:
    return {"kind": "cmp", "field": field, "op": op, "value": value}


def _ex(field: str) -> dict[str, Any]:
    return _cmp(field, "exists")


def _ev(stream: str, **kw: Any) -> dict[str, Any]:
    return {"kind": "event", "stream": stream, **kw}


def _seq(steps: list[dict[str, Any]], **kw: Any) -> Rule:
    return rule({"kind": "sequence", "steps": steps, **kw})


def _where(pred: dict[str, Any], lang: str) -> str:
    r = rule({"kind": "event", "stream": "s", "where": pred})
    return explain(r, lang).steps[0]  # type: ignore[arg-type]


# ------------------------------------------------------------------ 1. negation / grouping
A, B, C = _ex("a"), _ex("b"), _ex("c")
GROUPS = [
    (
        {"kind": "not", "item": {"kind": "and", "items": [A, B]}},
        "it is not true that (`a` exists and `b` exists)",
        "no ocurre lo siguiente: (`a` existe y `b` existe)",
    ),
    (
        {"kind": "not", "item": {"kind": "or", "items": [A, B]}},
        "it is not true that (`a` exists or `b` exists)",
        "no ocurre lo siguiente: (`a` existe o `b` existe)",
    ),
    (
        {"kind": "not", "item": {"kind": "not", "item": A}},
        "it is not true that (it is not true that `a` exists)",
        "no ocurre lo siguiente: (no ocurre lo siguiente: `a` existe)",
    ),
    (
        {"kind": "not", "item": A},
        "it is not true that `a` exists",
        "no ocurre lo siguiente: `a` existe",
    ),
    (
        {"kind": "and", "items": [{"kind": "or", "items": [A, B]}, C]},
        "(`a` exists or `b` exists) and `c` exists",
        "(`a` existe o `b` existe) y `c` existe",
    ),
    (
        {"kind": "or", "items": [{"kind": "and", "items": [A, B]}, C]},
        "(`a` exists and `b` exists) or `c` exists",
        "(`a` existe y `b` existe) o `c` existe",
    ),
]


@pytest.mark.parametrize(("pred", "en", "es"), GROUPS)
def test_negation_and_nested_groups_are_unambiguous(pred: dict[str, Any], en: str, es: str) -> None:
    assert _where(pred, "en") == f"Event: an event from stream `s` where {en}."
    assert _where(pred, "es") == f"Evento: un evento del stream `s` donde {es}."


# ------------------------------------------------------------------ 2/3/4/6. not steps
def test_trailing_not_after_two_steps_is_anchored_to_the_sequence_start() -> None:
    r = _seq(
        [{"event": _ev("a")}, {"event": _ev("b")}, {"event": _ev("c"), "mode": "not"}],
        within_ms=60_000,
    )
    en = explain(r, "en")
    assert en.steps == (
        "Step 1: an event from stream `a`.",
        (
            "Step 2: an event from stream `b`, after the last matched step "
            "(other events may occur in between)."
        ),
        (
            "Step 3: absence of an event from stream `c`, after the last matched step, "
            "within 1 minute of the start of the sequence (the first step)."
        ),
        "The whole sequence must complete within 1 minute.",
    )
    assert en.summary == (
        "Raises an info alert when this sequence occurs: an event from stream `a`, followed by "
        "an event from stream `b`, with no event from stream `c` afterwards, within 1 minute."
    )
    es = explain(r, "es")
    assert es.steps == (
        "Paso 1: un evento del stream `a`.",
        (
            "Paso 2: un evento del stream `b`, tras el último paso emparejado "
            "(pueden ocurrir otros eventos entre medias)."
        ),
        (
            "Paso 3: ausencia de un evento del stream `c`, tras el último paso emparejado, "
            "en un plazo de 1 minuto desde el inicio de la secuencia (el primer paso)."
        ),
        "Toda la secuencia debe completarse en un plazo de 1 minuto.",
    )
    assert es.summary == (
        "Genera una alerta informativa cuando ocurre esta secuencia: un evento del stream `a`, "
        "y a continuación un evento del stream `b`, sin ningún evento del stream `c` después, "
        "en un plazo de 1 minuto."
    )


def test_every_not_after_the_last_match_step_is_trailing() -> None:
    r = _seq(
        [
            {"event": _ev("a")},
            {"event": _ev("x"), "mode": "not"},
            {"event": _ev("y"), "mode": "not"},
        ],
        within_ms=1000,
    )
    en = explain(r, "en")
    assert en.steps == (
        "Step 1: an event from stream `a`.",
        (
            "Step 2: absence of an event from stream `x`, after the last matched step, "
            "within 1 second of the start of the sequence (the first step)."
        ),
        (
            "Step 3: absence of an event from stream `y`, after the last matched step, "
            "within 1 second of the start of the sequence (the first step)."
        ),
        "The whole sequence must complete within 1 second.",
    )
    assert en.summary == (
        "Raises an info alert when this sequence occurs: an event from stream `a`, "
        "with no event from stream `x` afterwards, with no event from stream `y` afterwards, "
        "within 1 second."
    )
    assert explain(r, "es").steps[1:3] == (
        (
            "Paso 2: ausencia de un evento del stream `x`, tras el último paso emparejado, "
            "en un plazo de 1 segundo desde el inicio de la secuencia (el primer paso)."
        ),
        (
            "Paso 3: ausencia de un evento del stream `y`, tras el último paso emparejado, "
            "en un plazo de 1 segundo desde el inicio de la secuencia (el primer paso)."
        ),
    )


def test_compound_duration_in_trailing_not() -> None:
    r = _seq([{"event": _ev("a")}, {"event": _ev("x"), "mode": "not"}], within_ms=90_000)
    assert explain(r, "en").steps[1] == (
        "Step 2: absence of an event from stream `x`, after the last matched step, "
        "within 1 minute 30 seconds of the start of the sequence (the first step)."
    )
    assert explain(r, "es").steps[1] == (
        "Paso 2: ausencia de un evento del stream `x`, tras el último paso emparejado, "
        "en un plazo de 1 minuto y 30 segundos desde el inicio de la secuencia (el primer paso)."
    )


def test_strict_step_after_a_not_step_refers_to_the_last_matched_step() -> None:
    r = _seq(
        [
            {"event": _ev("a")},
            {"event": _ev("x"), "mode": "not"},
            {"event": _ev("b"), "contiguity": "strict"},
        ]
    )
    en = explain(r, "en")
    assert en.steps == (
        "Step 1: an event from stream `a`.",
        (
            "Step 2: absence of an event from stream `x`, between the last matched step "
            "and the next one."
        ),
        (
            "Step 3: an event from stream `b`, immediately after the last matched step "
            "with no other events in between."
        ),
    )
    assert en.summary == (
        "Raises an info alert when this sequence occurs: an event from stream `a`, followed by "
        "an event from stream `b`, with no event from stream `x` in between."
    )
    assert explain(r, "es").steps == (
        "Paso 1: un evento del stream `a`.",
        (
            "Paso 2: ausencia de un evento del stream `x`, entre el último paso emparejado "
            "y el siguiente."
        ),
        (
            "Paso 3: un evento del stream `b`, inmediatamente tras el último paso emparejado "
            "y sin otros eventos entre medias."
        ),
    )


# ------------------------------------------------------------------ 5. summary carries where/alias
def test_summary_carries_each_steps_where_and_alias() -> None:
    assert explain(fx.rising_temperature(), "en").summary == (
        "Raises a warning alert when this sequence occurs: an event from stream `sensor` "
        "(alias `a`), followed by an event from stream `sensor` (alias `b`) where `temp` is "
        "greater than the `temp` of `a`, followed by an event from stream `sensor` (alias `c`) "
        "where `temp` is greater than the `temp` of `b`, followed by an event from stream "
        "`sensor` where `pressure` is greater than 2, within 1 minute, "
        "separately for each `device`."
    )
    assert explain(fx.login_then_success(), "en").summary == (
        "Raises a critical alert when this sequence occurs: 3 or more events from stream `auth` "
        'where `status` is equal to "failure", followed by an event from stream `auth` where '
        '`status` is equal to "success", with no event from stream `auth` where `status` is '
        'equal to "mfa" in between, within 5 minutes, separately for each `user`.'
    )
    assert explain(fx.missing_payment(), "es").summary == (
        "Genera una alerta de advertencia cuando ocurre esta secuencia: un evento del stream "
        '`orders` (alias `o`) donde `type` es igual a "order_created", sin ningún evento del '
        'stream `orders` donde `type` es igual a "payment" y `order_id` es igual a `order_id` '
        "de `o` después, en un plazo de 10 minutos."
    )


def test_clipped_lines_and_summary_end_with_a_marker() -> None:
    values = [f"value-{i}" * 5 for i in range(500)]
    wide = {"kind": "and", "items": [_cmp(f"t{k}", "in", values) for k in range(6)]}
    r = rule({"kind": "event", "where": wide})
    line = explain(r, "en").steps[0]
    assert len(line) == MAX_LINE and line.endswith(" ...")
    r2 = rule(
        {"kind": "event", "where": _cmp("t", "in", values)},
        partition_by=["f" * 70 + str(i) for i in range(20)],
    )
    e = explain(r2, "en")
    assert len(e.summary) == MAX_SUMMARY and e.summary.endswith(" ...")
    assert all(len(n) <= MAX_LINE for n in e.notes)
    assert explain(r2, "en").notes[0].endswith(" ...")


# ------------------------------------------------------------------ 7. loops
def test_strict_loop() -> None:
    r = _seq(
        [
            {"event": _ev("a")},
            {"event": _ev("b"), "quantifier": {"min": 2, "max": None}, "contiguity": "strict"},
            {"event": _ev("c")},
        ]
    )
    assert explain(r, "en").steps[1] == (
        "Step 2: 2 or more events from stream `b`, immediately after the last matched step "
        "with no other events in between; at most 1000 kept (max_run_events); each repetition "
        "must immediately follow the previous one."
    )
    assert explain(r, "es").steps[1] == (
        "Paso 2: 2 o más eventos del stream `b`, inmediatamente tras el último paso emparejado "
        "y sin otros eventos entre medias; como mucho 1000 (max_run_events); cada repetición "
        "debe seguir inmediatamente a la anterior."
    )


def test_relaxed_loop_and_loop_on_the_first_step() -> None:
    r = _seq(
        [
            {"event": _ev("a"), "quantifier": {"min": 1, "max": 3}},
            {"event": _ev("b")},
        ]
    )
    assert explain(r, "en").steps[0] == (
        "Step 1: between 1 and 3 events from stream `a`; each repetition may be separated "
        "from the previous one by other events."
    )
    assert explain(r, "es").steps[0] == (
        "Paso 1: entre 1 y 3 eventos del stream `a`; cada repetición puede estar separada "
        "de la anterior por otros eventos."
    )
    # single event, first step: contiguity is meaningless, nothing is invented
    assert explain(r, "en").steps[1] == (
        "Step 2: an event from stream `b`, after the last matched step "
        "(other events may occur in between)."
    )


def test_any_loop_and_until_and_reluctant() -> None:
    r = _seq(
        [
            {
                "event": _ev("a"),
                "quantifier": {"min": 1, "max": None, "greedy": False, "until": _ex("x")},
            },
            {"event": _ev("b")},
        ]
    )
    assert explain(r, "en").steps[0] == (
        "Step 1: 1 or more events from stream `a`; at most 1000 kept (max_run_events); each "
        "repetition may be separated from the previous one by other events; as few as possible; repeating until an event arrives "
        "satisfying: `x` exists (that event is not counted in the repetitions)."
    )
    assert explain(r, "es").steps[0] == (
        "Paso 1: 1 o más eventos del stream `a`; como mucho 1000 (max_run_events); cada "
        "repetición puede estar separada de la anterior por otros eventos; el menor número posible; repitiéndose hasta que llegue "
        "un evento que cumpla: `x` existe (ese evento no se cuenta entre las repeticiones)."
    )
    r2 = _seq(
        [
            {"event": _ev("a"), "quantifier": {"min": 1, "max": 1, "greedy": False}},
            {"event": _ev("b"), "quantifier": {"min": 2, "max": 4}, "contiguity": "any"},
        ]
    )
    assert "as few as possible" not in explain(r2, "en").steps[0]
    assert (
        explain(r2, "en")
        .steps[1]
        .endswith(
            "; each repetition may be separated from the previous one by other events, "
            "considering every possible combination."
        )
    )


# ------------------------------------------------------------------ 8/9. aggregates, windows
def _agg(agg: str, lang: str) -> str:
    r = rule(
        {
            "kind": "window",
            "window": {"type": "sliding", "size_ms": 1000},
            "field": "v",
            "agg": agg,
            "op": ">",
            "value": 1,
        }
    )
    return explain(r, lang).steps[1]  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("agg", "en", "es"),
    [
        ("rate", "the rate (events per second)", "la tasa (eventos por segundo)"),
        (
            "delta",
            "the change (last value minus first value)",
            "la variación (último valor menos primer valor)",
        ),
        ("stddev", "the sample standard deviation", "la desviación típica muestral"),
        ("variance", "the sample variance", "la varianza muestral"),
        ("p50", "the median (p50)", "la mediana (p50)"),
        ("p99", "the 99th percentile", "el percentil 99"),
        ("distinct_count", "the number of distinct values", "el número de valores distintos"),
    ],
)
def test_aggregator_wording_matches_aggregates_py(agg: str, en: str, es: str) -> None:
    assert _agg(agg, "en") == f"Condition: {en} of `v` is greater than 1."
    assert _agg(agg, "es") == f"Condición: {es} de `v` es mayor que 1."


def test_window_note_says_evaluated_on_every_event() -> None:
    en = explain(fx.busy_customer(), "en").notes
    assert en[1] == (
        "The condition is evaluated on every incoming event of the stream, and an alert is "
        "raised each time it holds (not only once when the window closes)."
    )
    assert explain(fx.busy_customer(), "es").notes[1] == (
        "La condición se evalúa con cada evento entrante del stream y se genera una alerta "
        "cada vez que se cumple (no una sola vez al cerrarse la ventana)."
    )
    nested = rule({"kind": "any_of", "items": [fx.busy_customer().pattern.model_dump(), _ev("z")]})
    assert any("every incoming event" in n for n in explain(nested, "en").notes)
    assert not any("every incoming event" in n for n in explain(fx.correlation(), "en").notes)


def test_no_skip_wording() -> None:
    r = rule(
        {"kind": "sequence", "steps": [{"event": _ev("a")}, {"event": _ev("b")}]}, skip="no_skip"
    )
    assert explain(r, "en").notes[-1] == (
        "After a match, overlapping matches are still reported (no matches are omitted)."
    )
    assert explain(r, "es").notes[-1] == (
        "Tras una coincidencia, también se notifican las coincidencias solapadas "
        "(no se omite ninguna)."
    )

"""Deterministic IR -> natural-language explanation (``en``, ``es``).

Pure: imports only ``patternstudio.ir`` and the standard library, so the API, the NL layer, the UI
and the SDK can all reuse it. No LLM, no I/O, no mutation of the rule.

Output is plain text. Every user-supplied string (names, fields, values, aliases) is sanitised
(control characters and line breaks become a space) and clipped to ``MAX_TEXT`` characters before it
is placed in a sentence, so rule data can never inject a line break and the output stays bounded.

Templates live in ``NODE_TEMPLATES[kind][lang]`` and ``PREDICATE_TEMPLATES[kind][lang]``; a registry
test fails when a kind of the IR unions has no template in a language. Phrases are in ``PHRASES``.
"""

from __future__ import annotations

import unicodedata
from collections.abc import Callable
from dataclasses import dataclass
from functools import partial
from typing import Any, Literal

from patternstudio.ir.models import (
    AllOf,
    And,
    AnyOf,
    Cmp,
    EventNode,
    Not,
    Or,
    Quantifier,
    Ref,
    Rule,
    SequenceNode,
    Step,
    WindowNode,
)
from patternstudio.ir.validate import run_bounds

Lang = Literal["en", "es"]
LANGS: tuple[Lang, ...] = ("en", "es")

MAX_TEXT = 80  # per user-supplied string
MAX_LINE = 300  # per output line
MAX_SUMMARY = 600  # the one-sentence summary
MAX_STEPS = 50  # lines in ``steps`` (including the "... N more" marker)
MAX_DEPTH = 24  # nesting guard (predicates and pattern nodes)
MAX_LIST_ITEMS = 10


@dataclass(frozen=True)
class Explanation:
    summary: str
    steps: tuple[str, ...]
    notes: tuple[str, ...]


# --------------------------------------------------------------------------- phrases
PHRASES: dict[str, dict[str, str]] = {
    "en": {
        # comparison tails (after the subject)
        "op:>": "is greater than {v}",
        "op:<": "is less than {v}",
        "op:>=": "is at least {v}",
        "op:<=": "is at most {v}",
        "op:==": "is equal to {v}",
        "op:!=": "is not equal to {v}",
        "op:between": "is between {lo} and {hi}",
        "op:between_bad": "is between the bounds {v}",
        "op:in": "is one of {v}",
        "op:contains": "contains {v}",
        "op:starts_with": "starts with {v}",
        "op:ends_with": "ends with {v}",
        "op:regex": "matches the regular expression {v}",
        "op:exists": "exists",
        "ref": "the `{field}` of `{alias}`",
        "ref_bare": "the value `{path}`",
        "none": "null",
        "true": "true",
        "false": "false",
        "and_empty": "always true",
        "or_empty": "never true",
        "and_join": " and ",
        "or_join": " or ",
        "not": "it is not true that {x}",
        "too_deep": "...",
        # events
        "event": "{count} from stream `{stream}`{alias}{where}",
        "alias": " (alias `{alias}`)",
        "where": " where {pred}",
        "count_one": "an event",
        "count_exact": "exactly {n} events",
        "count_min": "{n} or more events",
        "count_range": "between {lo} and {hi} events",
        "q_reluctant": "as few as possible",
        "q_bound": "at most {n} kept (max_run_events)",
        "note_run_memory": (
            "An open sequence at its bounds keeps up to {n} events: about {size} per key, with "
            "events of 1 KB. One more event in a repeating step drops the sequence: an overflow."
        ),
        "q_until": (
            "repeating until an event arrives satisfying: {pred} (that event is not counted in "
            "the repetitions)"
        ),
        "event_line": "Event: {event}.",
        "event_summary": "{event} is received",
        # sequence
        "step_match": "Step {i}: {event}{contig}{extras}.",
        "step_not": "Step {i}: absence of {event}, {timing}.",
        "extras": "; {items}",
        "loop_strict": "each repetition must immediately follow the previous one",
        "loop_relaxed": "each repetition may be separated from the previous one by other events",
        "loop_any": (
            "each repetition may be separated from the previous one by other events, "
            "considering every possible combination"
        ),
        "contig_strict": (
            ", immediately after the last matched step with no other events in between"
        ),
        "contig_relaxed": ", after the last matched step (other events may occur in between)",
        "contig_any": (
            ", after the last matched step, considering every possible combination of events"
        ),
        "timing_between": "between the last matched step and the next one",
        "timing_before": "before the next step",
        "timing_within": (
            "after the last matched step, within {t} of the start of the sequence (the first "
            "step)"
        ),
        "timing_after": "after the last matched step",
        "timing_alone": "at any time",
        "seq_within": "The whole sequence must complete within {t}.",
        "seq_empty": "Empty sequence.",
        "seq_followed": ", followed by ",
        "seq_between": ", with no {event} in between",
        "seq_after": ", with no {event} afterwards",
        "seq_within_sum": ", within {t}",
        "seq_prefix": "this sequence occurs: {chain}",
        "seq_empty_sum": "an empty sequence occurs",
        "not_event_sum": "event from stream `{stream}`",
        "not_count": "an event",
        # window
        "window_line": "Window: stream `{stream}`{where}, grouped in {window}.",
        "window_cond": "Condition: {agg} of `{field}` {tail}.",
        "window_summary": "{agg} of `{field}` over {window} of stream `{stream}`{where} {tail}",
        "win_tumbling": "tumbling windows of {size}",
        "win_sliding": "sliding windows of {size}",
        "win_session": "session windows with a gap of {gap}",
        "win_nosize": "(unspecified size)",
        # composites
        "all_line": "All of the following must occur, in any order{within}:",
        "any_line": "Any one of the following triggers the alert:",
        "all_within": ", within {t}",
        "all_summary": "all of these occur, in any order{within}: {items}",
        "any_summary": "any of these occurs: {items}",
        "item_join": "; ",
        "item_bullet": "- Pattern {k}:",
        # aggregates
        "agg:avg": "the average",
        "agg:sum": "the sum",
        "agg:max": "the maximum",
        "agg:min": "the minimum",
        "agg:count": "the count",
        "agg:stddev": "the sample standard deviation",
        "agg:variance": "the sample variance",
        "agg:p50": "the median (p50)",
        "agg:p90": "the 90th percentile",
        "agg:p95": "the 95th percentile",
        "agg:p99": "the 99th percentile",
        "agg:rate": "the rate (events per second)",
        "agg:delta": "the change (last value minus first value)",
        "agg:first": "the first value",
        "agg:last": "the last value",
        "agg:distinct_count": "the number of distinct values",
        # time units: singular, plural
        "u:d": "day|days",
        "u:h": "hour|hours",
        "u:m": "minute|minutes",
        "u:s": "second|seconds",
        "u:ms": "millisecond|milliseconds",
        "dur_join": " ",
        "dur_last": " ",
        # top level
        "summary": "Raises {sev} when {clause}{per}.",
        "per_one": ", separately for each `{f}`",
        "per_many": ", separately for each combination of {fs}",
        "list_and": " and ",
        "note_partition": "Events are grouped by {fs}; each group is evaluated independently.",
        "note_window": (
            "The condition is evaluated on every incoming event of the stream, and an alert is "
            "raised each time it holds (not only once when the window closes)."
        ),
        "note_numeric": (
            "Only events whose {fs} is a number are counted; text values are ignored."
        ),
        "note_processing": "Time is processing time (when each event is processed).",
        "note_event": "Time is event time (the timestamp carried by each event).",
        "note_lateness": "Events up to {t} late are still accepted.",
        "note_no_lateness": "Late events are not accepted.",
        "note_no_skip": (
            "After a match, overlapping matches are still reported (no matches are omitted)."
        ),
        "note_skip_past_last": "After a match, overlapping matches are skipped.",
        "note_skip_to_next": "Only one match is reported per starting event.",
        "note_cooldown": "After raising an alert, the rule stays silent for {t}{part}.",
        "note_cooldown_part": " for the same partition",
        "truncated": "... {n} more",
    },
    "es": {
        "op:>": "es mayor que {v}",
        "op:<": "es menor que {v}",
        "op:>=": "es mayor o igual que {v}",
        "op:<=": "es menor o igual que {v}",
        "op:==": "es igual a {v}",
        "op:!=": "es distinto de {v}",
        "op:between": "está entre {lo} y {hi}",
        "op:between_bad": "está entre los límites {v}",
        "op:in": "es uno de {v}",
        "op:contains": "contiene {v}",
        "op:starts_with": "empieza por {v}",
        "op:ends_with": "termina en {v}",
        "op:regex": "coincide con la expresión regular {v}",
        "op:exists": "existe",
        "ref": "`{field}` de `{alias}`",
        "ref_bare": "el valor `{path}`",
        "none": "nulo",
        "true": "verdadero",
        "false": "falso",
        "and_empty": "siempre se cumple",
        "or_empty": "nunca se cumple",
        "and_join": " y ",
        "or_join": " o ",
        "not": "no ocurre lo siguiente: {x}",
        "too_deep": "...",
        "event": "{count} del stream `{stream}`{alias}{where}",
        "alias": " (alias `{alias}`)",
        "where": " donde {pred}",
        "count_one": "un evento",
        "count_exact": "exactamente {n} eventos",
        "count_min": "{n} o más eventos",
        "count_range": "entre {lo} y {hi} eventos",
        "q_reluctant": "el menor número posible",
        "q_bound": "como mucho {n} (max_run_events)",
        "note_run_memory": (
            "Una secuencia abierta en sus límites guarda hasta {n} eventos: unos {size} por "
            "clave, con eventos de 1 KB. Un evento más en un paso que se repite descarta la "
            "secuencia: un desbordamiento."
        ),
        "q_until": (
            "repitiéndose hasta que llegue un evento que cumpla: {pred} (ese evento no se "
            "cuenta entre las repeticiones)"
        ),
        "event_line": "Evento: {event}.",
        "event_summary": "se recibe {event}",
        "step_match": "Paso {i}: {event}{contig}{extras}.",
        "step_not": "Paso {i}: ausencia de {event}, {timing}.",
        "extras": "; {items}",
        "loop_strict": "cada repetición debe seguir inmediatamente a la anterior",
        "loop_relaxed": "cada repetición puede estar separada de la anterior por otros eventos",
        "loop_any": (
            "cada repetición puede estar separada de la anterior por otros eventos, "
            "considerando todas las combinaciones posibles"
        ),
        "contig_strict": (
            ", inmediatamente tras el último paso emparejado y sin otros eventos entre medias"
        ),
        "contig_relaxed": (
            ", tras el último paso emparejado (pueden ocurrir otros eventos entre medias)"
        ),
        "contig_any": (
            ", tras el último paso emparejado, considerando todas las combinaciones posibles "
            "de eventos"
        ),
        "timing_between": "entre el último paso emparejado y el siguiente",
        "timing_before": "antes del paso siguiente",
        "timing_within": (
            "tras el último paso emparejado, en un plazo de {t} desde el inicio de la "
            "secuencia (el primer paso)"
        ),
        "timing_after": "tras el último paso emparejado",
        "timing_alone": "en cualquier momento",
        "seq_within": "Toda la secuencia debe completarse en un plazo de {t}.",
        "seq_empty": "Secuencia vacía.",
        "seq_followed": ", y a continuación ",
        "seq_between": ", sin ningún {event} entre medias",
        "seq_after": ", sin ningún {event} después",
        "seq_within_sum": ", en un plazo de {t}",
        "seq_prefix": "ocurre esta secuencia: {chain}",
        "seq_empty_sum": "ocurre una secuencia vacía",
        "not_event_sum": "evento del stream `{stream}`",
        "not_count": "un evento",
        "window_line": "Ventana: stream `{stream}`{where}, agrupado en {window}.",
        "window_cond": "Condición: {agg} de `{field}` {tail}.",
        "window_summary": "{agg} de `{field}` en {window} del stream `{stream}`{where} {tail}",
        "win_tumbling": "ventanas fijas (tumbling) de {size}",
        "win_sliding": "ventanas deslizantes de {size}",
        "win_session": "ventanas de sesión con una inactividad de {gap}",
        "win_nosize": "(tamaño sin especificar)",
        "all_line": "Deben ocurrir todos los siguientes, en cualquier orden{within}:",
        "any_line": "Cualquiera de los siguientes activa la alerta:",
        "all_within": ", en un plazo de {t}",
        "all_summary": "ocurren todos estos, en cualquier orden{within}: {items}",
        "any_summary": "ocurre cualquiera de estos: {items}",
        "item_join": "; ",
        "item_bullet": "- Patrón {k}:",
        "agg:avg": "la media",
        "agg:sum": "la suma",
        "agg:max": "el máximo",
        "agg:min": "el mínimo",
        "agg:count": "el recuento",
        "agg:stddev": "la desviación típica muestral",
        "agg:variance": "la varianza muestral",
        "agg:p50": "la mediana (p50)",
        "agg:p90": "el percentil 90",
        "agg:p95": "el percentil 95",
        "agg:p99": "el percentil 99",
        "agg:rate": "la tasa (eventos por segundo)",
        "agg:delta": "la variación (último valor menos primer valor)",
        "agg:first": "el primer valor",
        "agg:last": "el último valor",
        "agg:distinct_count": "el número de valores distintos",
        "u:d": "día|días",
        "u:h": "hora|horas",
        "u:m": "minuto|minutos",
        "u:s": "segundo|segundos",
        "u:ms": "milisegundo|milisegundos",
        "dur_join": ", ",
        "dur_last": " y ",
        "summary": "Genera {sev} cuando {clause}{per}.",
        "per_one": ", por separado para cada `{f}`",
        "per_many": ", por separado para cada combinación de {fs}",
        "list_and": " y ",
        "note_partition": (
            "Los eventos se agrupan por {fs}; cada grupo se evalúa de forma independiente."
        ),
        "note_window": (
            "La condición se evalúa con cada evento entrante del stream y se genera una alerta "
            "cada vez que se cumple (no una sola vez al cerrarse la ventana)."
        ),
        "note_numeric": (
            "Solo se cuentan los eventos cuyo {fs} es un número; los valores de texto se ignoran."
        ),
        "note_processing": "El tiempo es el de procesamiento (cuando se procesa cada evento).",
        "note_event": "El tiempo es el del evento (la marca de tiempo que trae cada evento).",
        "note_lateness": "Se aceptan eventos con hasta {t} de retraso.",
        "note_no_lateness": "No se aceptan eventos tardíos.",
        "note_no_skip": (
            "Tras una coincidencia, también se notifican las coincidencias solapadas (no se "
            "omite ninguna)."
        ),
        "note_skip_past_last": "Tras una coincidencia, se omiten las coincidencias solapadas.",
        "note_skip_to_next": "Solo se notifica una coincidencia por cada evento inicial.",
        "note_cooldown": (
            "Tras generar una alerta, la regla permanece en silencio durante {t}{part}."
        ),
        "note_cooldown_part": " para la misma partición",
        "truncated": "... {n} más",
    },
}  # fmt: skip

# severity words differ in the noun phrase: "an info alert" / "una alerta informativa"
_SEVERITY_ALERT: dict[str, dict[str, str]] = {
    "en": {"info": "an info alert", "warning": "a warning alert", "critical": "a critical alert"},
    "es": {
        "info": "una alerta informativa",
        "warning": "una alerta de advertencia",
        "critical": "una alerta crítica",
    },
}


# --------------------------------------------------------------------------- text helpers
def _clean(text: str) -> str:
    """Control, format, line/paragraph separators and unassigned characters -> one space each."""
    return "".join(
        " " if unicodedata.category(c) in ("Cc", "Cf", "Cs", "Co", "Cn", "Zl", "Zp") else c
        for c in text
    )


def _clip(text: str, limit: int = MAX_TEXT) -> str:
    return text if len(text) <= limit else text[: limit - 3] + "..."


def _clip_marked(text: str, limit: int) -> str:
    """Whole lines/summary: a clipped text always ends with the `` ...`` marker."""
    return text if len(text) <= limit else text[: limit - 4] + " ..."


def _t(value: object) -> str:
    """A user-supplied string, safe to embed: sanitised and at most ``MAX_TEXT`` characters."""
    return _clip(_clean(str(value)))


@dataclass(frozen=True)
class _Ctx:
    lang: Lang
    depth: int = 0

    def p(self, key: str, **kw: object) -> str:
        return PHRASES[self.lang][key].format(**kw)

    def deeper(self) -> _Ctx:
        return _Ctx(self.lang, self.depth + 1)


def _value(ctx: _Ctx, v: object) -> str:
    """Render a literal (``Any``) JSON-ish value as text, bounded to ``MAX_TEXT``."""
    if isinstance(v, Ref):
        return _ref(ctx, v)
    if v is None:
        return ctx.p("none")
    if isinstance(v, bool):
        return ctx.p("true" if v else "false")
    if isinstance(v, str):
        return '"' + _clip(_clean(v), MAX_TEXT - 2) + '"'
    if isinstance(v, (int, float)):
        return _clip(_clean(repr(v)))
    if isinstance(v, (list, tuple)):
        shown = [_value(ctx, x) for x in v[:MAX_LIST_ITEMS]]
        more = ", ..." if len(v) > MAX_LIST_ITEMS else ""
        return _clip("[" + ", ".join(shown) + more + "]")
    return _t(v)


def _ref(ctx: _Ctx, r: Ref) -> str:
    alias, dot, field = r.ref.partition(".")
    if not dot:
        return ctx.p("ref_bare", path=_t(r.ref))
    return ctx.p("ref", alias=_t(alias), field=_t(field))


def _field(f: str) -> str:
    return f"`{_t(f)}`"


def _list(ctx: _Ctx, names: list[str]) -> str:
    items = [_field(n) for n in names]
    if len(items) <= 1:
        return "".join(items)
    return ", ".join(items[:-1]) + ctx.p("list_and") + items[-1]


def _duration(ctx: _Ctx, ms: int) -> str:
    """90000 -> '1 minute 30 seconds' / '1 minuto y 30 segundos'."""
    ms = max(ms, 0)
    parts: list[str] = []
    for unit, size in (("d", 86_400_000), ("h", 3_600_000), ("m", 60_000), ("s", 1000), ("ms", 1)):
        n, ms = divmod(ms, size)
        if n:
            one, many = ctx.p("u:" + unit).split("|")
            parts.append(f"{n} {one if n == 1 else many}")
    if not parts:
        return "0 " + ctx.p("u:ms").split("|")[1]
    if len(parts) == 1:
        return parts[0]
    return ctx.p("dur_join").join(parts[:-1]) + ctx.p("dur_last") + parts[-1]


def _cmp_tail(ctx: _Ctx, op: str, value: object) -> str:
    if op == "exists":
        return ctx.p("op:exists")
    if op == "between":
        if isinstance(value, (list, tuple)) and len(value) == 2:
            return ctx.p("op:between", lo=_value(ctx, value[0]), hi=_value(ctx, value[1]))
        return ctx.p("op:between_bad", v=_value(ctx, value))
    key = "op:" + op
    if key not in PHRASES[ctx.lang]:
        return _t(op) + " " + _value(ctx, value)
    return ctx.p(key, v=_value(ctx, value))


# --------------------------------------------------------------------------- predicates
def _pred(ctx: _Ctx, node: Any) -> str:
    if ctx.depth > MAX_DEPTH:
        return ctx.p("too_deep")
    return PREDICATE_TEMPLATES[node.kind][ctx.lang](ctx.deeper(), node)


def _pred_cmp(lang: Lang, ctx: _Ctx, node: Cmp) -> str:
    return f"{_field(node.field)} {_cmp_tail(ctx, node.op, node.value)}"


def _pred_group(lang: Lang, ctx: _Ctx, node: And | Or) -> str:
    if not node.items:
        return ctx.p("and_empty" if node.kind == "and" else "or_empty")
    parts = []
    for item in node.items:
        text = _pred(ctx, item)
        parts.append(text if item.kind == "cmp" or len(node.items) == 1 else f"({text})")
    return ctx.p(node.kind + "_join").join(parts)


def _pred_not(lang: Lang, ctx: _Ctx, node: Not) -> str:
    text = _pred(ctx, node.item)
    return ctx.p("not", x=text if node.item.kind == "cmp" else f"({text})")


PredicateTemplate = Callable[[_Ctx, Any], str]
PREDICATE_TEMPLATES: dict[str, dict[str, PredicateTemplate]] = {
    "cmp": {lang: partial(_pred_cmp, lang) for lang in LANGS},
    "and": {lang: partial(_pred_group, lang) for lang in LANGS},
    "or": {lang: partial(_pred_group, lang) for lang in LANGS},
    "not": {lang: partial(_pred_not, lang) for lang in LANGS},
}


# --------------------------------------------------------------------------- pattern nodes
@dataclass(frozen=True)
class _Out:
    summary: str  # a clause that completes "... when <summary>"
    lines: tuple[str, ...]


def _node(ctx: _Ctx, node: Any) -> _Out:
    if ctx.depth > MAX_DEPTH:
        return _Out(ctx.p("too_deep"), (ctx.p("too_deep"),))
    return NODE_TEMPLATES[node.kind][ctx.lang](ctx.deeper(), node)


def _event_text(ctx: _Ctx, ev: EventNode, count: str, extras: str = "") -> str:
    alias = ctx.p("alias", alias=_t(ev.alias)) if ev.alias else ""
    where = ctx.p("where", pred=_pred(ctx, ev.where)) if ev.where is not None else ""
    return ctx.p("event", count=count, stream=_t(ev.stream), alias=alias, where=where) + extras


def _count_text(ctx: _Ctx, q: Quantifier | None) -> str:
    if q is None or (q.min == 1 and q.max == 1):
        return ctx.p("count_one")
    if q.max is None:
        return ctx.p("count_min", n=q.min)
    if q.min == q.max:
        return ctx.p("count_exact", n=q.min)
    return ctx.p("count_range", lo=q.min, hi=q.max)


def _node_event(lang: Lang, ctx: _Ctx, node: EventNode) -> _Out:
    text = _event_text(ctx, node, ctx.p("count_one"))
    return _Out(ctx.p("event_summary", event=text), (ctx.p("event_line", event=text),))


def _step_line(ctx: _Ctx, i: int, step: Step, bounds: _Bounds, within: int | None) -> str:
    idx = i - 1
    if step.mode == "not":
        event = _event_text(ctx, step.event, ctx.p("count_one"))
        if idx > bounds.last_match:  # every ``not`` after the last match step is trailing
            timing = (
                ctx.p("timing_within", t=_duration(ctx, within))
                if within is not None
                else ctx.p("timing_after")
            )
        elif idx < bounds.first_match:
            timing = ctx.p("timing_before")
        else:
            timing = ctx.p("timing_between")
        return ctx.p("step_not", i=i, event=event, timing=timing)
    q = step.quantifier
    items: list[str] = []
    if q is not None and q.max != 1:
        # the bound first: a long ``until`` may be clipped, the bound never (R26)
        if q.max is None and q.max_run_events is not None:
            items.append(ctx.p("q_bound", n=q.max_run_events))
        items.append(ctx.p("loop_" + step.contiguity))
        if not q.greedy:
            items.append(ctx.p("q_reluctant"))
        if q.until is not None:
            items.append(ctx.p("q_until", pred=_pred(ctx, q.until)))
    extras = ctx.p("extras", items="; ".join(items)) if items else ""
    event = _event_text(ctx, step.event, _count_text(ctx, q))
    contig = "" if idx == bounds.first_match else ctx.p("contig_" + step.contiguity)
    return ctx.p("step_match", i=i, event=event, extras=extras, contig=contig)


@dataclass(frozen=True)
class _Bounds:
    first_match: int
    last_match: int


def _short_step(ctx: _Ctx, step: Step) -> str:
    if step.mode == "not":
        where = ctx.p("where", pred=_pred(ctx, step.event.where)) if step.event.where else ""
        return ctx.p("not_event_sum", stream=_t(step.event.stream)) + where
    return _event_text(ctx, step.event, _count_text(ctx, step.quantifier))


def _node_sequence(lang: Lang, ctx: _Ctx, node: SequenceNode) -> _Out:
    steps = node.steps
    match_idx = [k for k, s in enumerate(steps) if s.mode == "match"]
    if not steps or not match_idx:
        return _Out(ctx.p("seq_empty_sum"), (ctx.p("seq_empty"),))
    bounds = _Bounds(match_idx[0], match_idx[-1])
    lines = [_step_line(ctx, i, s, bounds, node.within_ms) for i, s in enumerate(steps, 1)]
    if node.within_ms is not None:
        lines.append(ctx.p("seq_within", t=_duration(ctx, node.within_ms)))
    chain = ctx.p("seq_followed").join(_short_step(ctx, steps[k]) for k in match_idx)
    for k, s in enumerate(steps):
        if s.mode == "not":
            key = "seq_after" if k > bounds.last_match else "seq_between"
            chain += ctx.p(key, event=_short_step(ctx, s))
    if node.within_ms is not None:
        chain += ctx.p("seq_within_sum", t=_duration(ctx, node.within_ms))
    return _Out(ctx.p("seq_prefix", chain=chain), tuple(lines))


def _node_window(lang: Lang, ctx: _Ctx, node: WindowNode) -> _Out:
    w = node.window
    if w.type == "session":
        window = ctx.p("win_session", gap=_duration(ctx, w.gap_ms) if w.gap_ms is not None else "?")
    else:
        size = _duration(ctx, w.size_ms) if w.size_ms is not None else ctx.p("win_nosize")
        window = ctx.p("win_" + w.type, size=size)
    where = ctx.p("where", pred=_pred(ctx, node.where)) if node.where is not None else ""
    agg_key = "agg:" + node.agg
    agg_word = ctx.p(agg_key) if agg_key in PHRASES[ctx.lang] else _t(node.agg)
    tail = _cmp_tail(ctx, node.op, node.value)
    field = _t(node.field)
    summary = ctx.p(
        "window_summary", agg=agg_word, field=field, window=window, stream=_t(node.stream),
        where=where, tail=tail,
    )  # fmt: skip
    lines = (
        ctx.p("window_line", stream=_t(node.stream), where=where, window=window),
        ctx.p("window_cond", agg=agg_word, field=field, tail=tail),
    )
    return _Out(summary, lines)


def _children(ctx: _Ctx, items: list[Any]) -> tuple[list[str], list[str]]:
    summaries: list[str] = []
    lines: list[str] = []
    for k, item in enumerate(items, 1):
        out = _node(ctx, item)
        summaries.append(f"({out.summary})")
        lines.append(ctx.p("item_bullet", k=k))
        lines.extend("  " + ln for ln in out.lines)
    return summaries, lines


def _node_all_of(lang: Lang, ctx: _Ctx, node: AllOf) -> _Out:
    within = ctx.p("all_within", t=_duration(ctx, node.within_ms)) if node.within_ms else ""
    summaries, lines = _children(ctx, list(node.items))
    summary = ctx.p("all_summary", within=within, items=ctx.p("item_join").join(summaries))
    return _Out(summary, (ctx.p("all_line", within=within), *lines))


def _node_any_of(lang: Lang, ctx: _Ctx, node: AnyOf) -> _Out:
    summaries, lines = _children(ctx, list(node.items))
    summary = ctx.p("any_summary", items=ctx.p("item_join").join(summaries))
    return _Out(summary, (ctx.p("any_line"), *lines))


NodeTemplate = Callable[[_Ctx, Any], _Out]
NODE_TEMPLATES: dict[str, dict[str, NodeTemplate]] = {
    "event": {lang: partial(_node_event, lang) for lang in LANGS},
    "sequence": {lang: partial(_node_sequence, lang) for lang in LANGS},
    "window": {lang: partial(_node_window, lang) for lang in LANGS},
    "all_of": {lang: partial(_node_all_of, lang) for lang in LANGS},
    "any_of": {lang: partial(_node_any_of, lang) for lang in LANGS},
}


# --------------------------------------------------------------------------- entry point
def _cap_lines(ctx: _Ctx, lines: list[str]) -> tuple[str, ...]:
    out = [_clip_marked(_clean(ln), MAX_LINE) for ln in lines]
    if len(out) > MAX_STEPS:
        keep = MAX_STEPS - 1
        out = [*out[:keep], ctx.p("truncated", n=len(lines) - keep)]
    return tuple(out)


def _has_kind(node: Any, kind: str, depth: int) -> bool:
    if node.kind == kind:
        return True
    if depth > MAX_DEPTH or node.kind not in ("all_of", "any_of"):
        return False
    return any(_has_kind(c, kind, depth + 1) for c in node.items)


def _counted_fields(node: Any, depth: int = 0) -> list[str]:
    """Fields of the ``count``/``distinct_count`` windows, in order and without repeats."""
    if node.kind == "window":
        return [node.field] if node.agg in ("count", "distinct_count") else []
    if depth > MAX_DEPTH or node.kind not in ("all_of", "any_of"):
        return []
    return list(dict.fromkeys(f for c in node.items for f in _counted_fields(c, depth + 1)))


def _notes(ctx: _Ctx, rule: Rule) -> list[str]:
    notes: list[str] = []
    if rule.partition_by:
        notes.append(ctx.p("note_partition", fs=_list(ctx, rule.partition_by)))
    if _has_kind(rule.pattern, "window", 0):
        notes.append(ctx.p("note_window"))
        counted = _counted_fields(rule.pattern)
        if counted:
            notes.append(ctx.p("note_numeric", fs=_list(ctx, counted)))
    if rule.time_semantics == "event":
        notes.append(ctx.p("note_event"))
        if rule.allowed_lateness_ms > 0:
            notes.append(ctx.p("note_lateness", t=_duration(ctx, rule.allowed_lateness_ms)))
        else:
            notes.append(ctx.p("note_no_lateness"))
    else:
        notes.append(ctx.p("note_processing"))
    if _has_kind(rule.pattern, "sequence", 0):
        notes.append(ctx.p("note_" + rule.skip))
    if rule.cooldown_ms > 0:
        part = ctx.p("note_cooldown_part") if rule.partition_by else ""
        notes.append(ctx.p("note_cooldown", t=_duration(ctx, rule.cooldown_ms), part=part))
    held = bounded_run_events(rule)
    if held is not None:
        size = _bytes(ctx, held * EVENT_BYTES_ESTIMATE)
        notes.append(ctx.p("note_run_memory", n=held, size=size))
    return notes


EVENT_BYTES_ESTIMATE = 1024
"""Memory of one event that a sequence keeps, for :func:`memory_estimate_bytes`."""


def bounded_run_events(rule: Rule) -> int | None:
    """The most events that the open sequences of ``rule`` keep for one key at their bounds (one
    run each: the ``max`` of each step, or its ``max_run_events``); ``None`` when no step of it
    repeats without ``max`` (R26)."""
    if not run_bounds(rule):
        return None
    total = 0
    nodes: list[Any] = [rule.pattern]
    while nodes:
        node = nodes.pop()
        if isinstance(node, SequenceNode):
            for step in node.steps:
                q = step.quantifier
                if step.mode != "match":
                    continue
                if q is None:
                    total += 1
                elif q.max is not None:
                    total += q.max
                else:
                    total += q.max_run_events or q.min
        elif isinstance(node, (AllOf, AnyOf)):
            nodes.extend(node.items)
    return total


def memory_estimate_bytes(rule: Rule) -> int | None:
    """An estimate of the memory of one open sequence per key of ``rule`` at its bounds, with
    events of :data:`EVENT_BYTES_ESTIMATE` bytes; ``None`` when it has no run bound (R26)."""
    held = bounded_run_events(rule)
    return None if held is None else held * EVENT_BYTES_ESTIMATE


def _bytes(ctx: _Ctx, n: int) -> str:
    text = f"{n / 1_000_000:.1f} MB" if n >= 1_000_000 else f"{-(-n // 1000)} KB"
    return text.replace(".", ",") if ctx.lang == "es" else text


def explain(rule: Rule, lang: Lang = "en") -> Explanation:
    """Explain ``rule`` in ``lang``; deterministic, never mutates ``rule``."""
    if lang not in LANGS:
        raise ValueError(f"unsupported language: {lang!r}")
    ctx = _Ctx(lang)
    out = _node(ctx, rule.pattern)
    if not rule.partition_by:
        per = ""
    elif len(rule.partition_by) == 1:
        per = ctx.p("per_one", f=_t(rule.partition_by[0]))
    else:
        per = ctx.p("per_many", fs=_list(ctx, rule.partition_by))
    summary = ctx.p(
        "summary",
        sev=_SEVERITY_ALERT[ctx.lang][rule.severity],
        clause=out.summary,
        per=per,
    )
    return Explanation(
        summary=_clip_marked(_clean(summary), MAX_SUMMARY),
        steps=_cap_lines(ctx, list(out.lines)),
        notes=_cap_lines(ctx, _notes(ctx, rule)),
    )

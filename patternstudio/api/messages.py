"""The messages of the API in Spanish, for clients that ask for them with ``Accept-Language``.

The English text is the identifier, as in gettext: the code that finds a problem writes it in
English and knows nothing of languages, and the routes translate what they answer. ``{name}`` stands
for a value, which is translated too when it is a message itself. What is not in ``messages_es``
stays in English (``tests/unit/api/test_messages.py`` looks for messages of the API that are missing
there). The codes of the errors and the texts in the logs never change.
"""

from __future__ import annotations

import re
from functools import lru_cache
from typing import Any

from starlette.requests import Request

from patternstudio.api.messages_es import ES
from patternstudio.explain import Lang

_SLOT = re.compile(r"\{(\w+)\}")
MAX_CHARS = 1000  # matching a longer text takes too long, and no message of the API is so long
_CUT = "..."  # the end of a message that was too long (see ``trunc``)


def _pattern(template: str) -> str:
    return "".join(
        f"(?P<{part}>.+?)" if i % 2 else re.escape(part)
        for i, part in enumerate(_SLOT.split(template))
    )


# those with most fixed text first: "Input should be {rest}" fits everything that is more exact
_ORDER = sorted((t for t in ES if "{" in t), key=lambda t: -len(_SLOT.sub("", t)))
_TEMPLATES = [(re.compile(_pattern(t), re.DOTALL), t.rpartition("}")[2], ES[t]) for t in _ORDER]


@lru_cache(maxsize=2048)
def translate(message: str, lang: Lang) -> str:
    """``message`` in ``lang``, or as it is when there is no translation."""
    if lang == "en" or len(message) > MAX_CHARS:
        return message
    if message in ES:
        return ES[message]
    whole = [message]
    if message.endswith(_CUT):
        cut = message.removesuffix(_CUT)
        whole += [
            cut.removesuffix(tail[:n]) + tail
            for tail in dict.fromkeys(tail for _, tail, _ in _TEMPLATES if tail)
            for n in range(len(tail), 0, -1)
            if cut.endswith(tail[:n]) and n >= 3
        ]
        whole += [full for full in ES if len(cut) > 20 and full.startswith(cut)]
    for candidate in whole:
        if candidate in ES:
            return ES[candidate]
        for pattern, _, spanish in _TEMPLATES:
            found = pattern.fullmatch(candidate)
            if found:
                values = {name: translate(v, lang) for name, v in found.groupdict().items()}
                return _SLOT.sub(lambda slot, v=values: v[slot[1]], spanish)  # type: ignore[misc]
    return message


_PLACE = re.compile(r"(\$|[A-Za-z_][\w.\[\]]*): (.+)", re.DOTALL)


def translate_line(line: str, lang: Lang) -> str:
    """Like :func:`translate`, for a message with its place before it (``pattern.steps: ...``)."""
    out = translate(line, lang)
    found = _PLACE.fullmatch(line) if out == line else None
    return f"{found[1]}: {translate(found[2], lang)}" if found else out


_TEXTS = frozenset({"message", "msg", "reason", "note"})


def translate_details(details: Any, lang: Lang) -> Any:
    """The details of an error, or a list of rejections, with their texts translated."""
    if isinstance(details, list):
        return [translate_details(d, lang) for d in details]
    if isinstance(details, dict):
        return {
            k: translate(v, lang) if k in _TEXTS and isinstance(v, str) else v
            for k, v in details.items()
        }
    return details


def request_lang(accept_language: str | None) -> Lang:
    """The one of the two languages that an ``Accept-Language`` header prefers; English if none."""
    best: tuple[float, Lang] = (0.0, "en")
    for part in (accept_language or "")[:200].lower().split(","):
        tag, _, q = part.partition(";")
        lang = tag.strip().split("-")[0]
        try:
            weight = float(q.strip().removeprefix("q=")) if q else 1.0
        except ValueError:
            continue
        if weight > best[0] and lang in ("en", "es"):
            best = (weight, "es" if lang == "es" else "en")
    return best[1]


def lang_of(request: Request) -> Lang:
    return request_lang(request.headers.get("accept-language"))

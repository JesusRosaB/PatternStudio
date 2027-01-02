"""``upgrade-check FILE``: what 3.0 does otherwise with the rules, tokens, webhooks and settings of
2.x (design section 11, step 0). It changes nothing: run it with 2.1 still running.

**FILE** is one of:

* a SQLite file: the database of one server (``--db``) or what ``export-db`` wrote. It is opened
  as a file that never changes (``mode=ro&immutable=1``), so SQLite writes nothing, not even a
  ``-wal`` or ``-shm`` beside it. A database with changes in its ``-wal`` or a ``-journal`` (a
  server still holds it) is copied with them into a temporary directory and read there.
* the records of a config topic: one JSON object ``{"key": ..., "value": ...}`` per line, as the
  fixtures of 2.1 hold them, or ``KEY<TAB>VALUE`` lines as ``kafka-console-consumer.sh --property
  print.key=true --property key.separator=<TAB>`` prints them (``deploy/ha/init.sh`` runs it). The
  newest value of each key counts; ``null`` deletes. Only these hold the webhooks of 2.1: neither a
  database of 2.x nor ``export-db`` has them.

The environment gives the tokens (``PATTERNSTUDIO_API_TOKENS``, ``PATTERNSTUDIO_API_TOKENS_FILE``)
and the settings (``PATTERNSTUDIO_API_*``) that the API of 3.0 would get.

**Sections** (:data:`SECTIONS`; every rule is its newest version, the one that is deployed):

``broken``
    Rules that 3.0 refuses (:func:`patternstudio.ir.upgrade.upgrade`): they stay as broken
    versions, kept and listed but not deployed. ``invalid_literal`` (R10): ``>``, ``>=``, ``<``,
    ``<=`` or ``between`` without numbers; ``contains``, ``starts_with``, ``ends_with`` or
    ``regex`` without a text; ``in`` without a list; a window compared with another operator than
    these or ``==``, ``!=``. Some of them matched in 2.1 only because 2.1 turned values into text
    or numbers (``contains 7``, ``regex 5.0``, ``in 3``, a window ``== "3"``).
    ``regex_unsupported`` (R29): a pattern that RE2 refuses (backreferences, lookaround, ...).
``numeric_comparisons``
    Fields that 2.x rules compare with numbers or booleans. 3.0 does not convert (R9): ``"75"`` is
    not 75, ``true`` is not 1. The producers must send JSON numbers and booleans.
``regex_meaning``
    Patterns with constructs that mean something else on RE2: ``\\d``, ``\\w``, ``\\s``, ``\\b``
    (and their capitals) are ASCII only, ``\\s`` does not match ``\\v``, ``[[:alpha:]]`` is a POSIX
    class, and ``$`` without ``(?m)`` does not match before a final newline. ``{,m}`` keeps its
    meaning (it is rewritten to ``{0,m}``) and is not listed.
``windows_every_event``
    Tumbling and session windows of 2.x: the upgrade gives them ``emit: "every_event"``, so they
    keep alerting at every event as in 2.1, while new ones alert once at close (D2, R8).
``run_bound_default``
    Repeating steps without ``max``: a run holds up to 1 000 events in 3.0, 200 in 2.1 (P6).
``bare_tokens``
    Tokens as 2.1 wrote them: without a name and scopes they get ``admin`` (D4); one with ``:``
    now reads as ``name:scopes:secret`` and is refused, or gets a short secret and other rights;
    and ``refused_together``: tokens that are good alone, but two of them have one name or one
    secret, so 3.0 does not start. Each is named by its place, never by a piece of it.
``http_webhooks``
    Webhooks with an ``http://`` URL beyond loopback, which 3.0 does not deliver unless
    ``PATTERNSTUDIO_API_WEBHOOK_ALLOW_HTTP`` is set (D5). Only the host is shown: a path or a query
    can be a secret. A host name other than ``localhost`` is listed (nothing is resolved).
``settings_gone``
    ``PATTERNSTUDIO_API_*`` variables that 3.0 no longer reads; with ``MAX_RUN_EVENTS`` it does
    not start.

Exit code ``0`` when every section is empty, ``1`` when one lists something, ``2`` when the file
cannot be read.
"""

from __future__ import annotations

import ipaddress
import json
import os
import re
import shutil
import sqlite3
import sys
import tempfile
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal, TextIO
from urllib.parse import urlsplit

from patternstudio.api.scopes import MIN_SECRET_CHARS, refused_together, upgrade_notes
from patternstudio.ir.models import DEFAULT_MAX_RUN_EVENTS
from patternstudio.ir.upgrade import UpgradeError, upgrade

ORDER = (
    "broken",
    "numeric_comparisons",
    "regex_meaning",
    "windows_every_event",
    "run_bound_default",
    "bare_tokens",
    "http_webhooks",
    "settings_gone",
)
SECTIONS = frozenset(ORDER)

TITLES = {
    "broken": "rules that 3.0 keeps as broken versions and does not deploy",
    "numeric_comparisons": "rules that compare numbers or booleans, which 3.0 never converts",
    "regex_meaning": "patterns whose classes mean something else on RE2",
    "windows_every_event": "windows that keep alerting at every event",
    "run_bound_default": "repeating steps whose runs get the bound of 3.0",
    "bare_tokens": "tokens that 3.0 reads otherwise",
    "http_webhooks": "webhooks with http:// beyond loopback",
    "settings_gone": "settings that 3.0 no longer reads",
}
FIXES = {
    "broken": "correct each rule after the upgrade: numbers for > >= < <= between, a text for "
    "contains, starts_with, ends_with and regex, a list for in, a window compared with > >= < <= "
    "== != or between, a regex without backreferences or lookaround. Until then it does not run",
    "numeric_comparisons": "make the producers send these fields as JSON numbers and booleans: "
    '"75" no longer equals or exceeds 75, and true is not 1',
    "regex_meaning": "these classes match ASCII only on RE2; use \\pN, \\pL or explicit sets "
    "where the text is not ASCII, (?m) for $ before a newline, and [[:alpha:]] only as a POSIX "
    "class",
    "windows_every_event": "nothing, if they should alert as in 2.1; save them with emit: "
    '"on_close" to get one alert when the window closes',
    "run_bound_default": f"nothing, if {DEFAULT_MAX_RUN_EVENTS} events are enough for a run; "
    "else set max_run_events on the step",
    "bare_tokens": "write each token as name:scope+scope:secret with a secret of at least "
    f"{MIN_SECRET_CHARS} random characters (docs/api.md, Tokens)",
    "http_webhooks": "give each one an https:// URL, or set "
    "PATTERNSTUDIO_API_WEBHOOK_ALLOW_HTTP=true (its alerts and headers travel unencrypted)",
    "settings_gone": "remove them",
}
GONE = {
    "PATTERNSTUDIO_API_V1_KEY_FIELD": "rule format 1 and its API are gone",
    "PATTERNSTUDIO_API_MAX_RUN_EVENTS": "the API of 3.0 refuses to start with it: each rule states "
    "its max_run_events now (run_bound_default), and PATTERNSTUDIO_API_MAX_RUN_EVENTS_CAP is the "
    "most that a rule may state",
}
"""Variables of 2.x that 3.0 does not read, and why; with some of them it refuses to start."""

_SQLITE = b"SQLite format 3\x00"
_TRUE = {"1", "true", "yes", "on"}
_ORDERED = {">", ">=", "<", "<="}
_FIELDLESS = {"count", "distinct_count"}  # aggregates that never read the value of the field
_ASCII_CLASSES = "dDwWsSbB"
_MULTILINE = re.compile(r"\(\?[a-zA-Z]*m[a-zA-Z]*[:)]")
_POSIX = re.compile(r"\[:\^?[a-z]+:\]")

Report = dict[str, list[dict[str, Any]]]


class Unreadable(Exception):
    """The file is no database, export or config records of PatternStudio."""


@dataclass
class _Content:
    rules: dict[str, Any] = field(default_factory=dict)  # id -> stored document
    webhooks: dict[str, str | None] = field(default_factory=dict)  # id -> URL; None: sealed
    records: bool = False  # the records of a config topic, not a database


# -- the command ----------------------------------------------------------------------------------
def main(
    path: Path,
    *,
    as_json: bool = False,
    env: Mapping[str, str] | None = None,
    out: TextIO | None = None,
) -> int:
    """``upgrade-check``: prints the report; returns the exit code."""
    out = sys.stdout if out is None else out
    try:
        content = read(path)
    except Unreadable as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    report = build_report(content, os.environ if env is None else env)
    if as_json:
        json.dump(report, out, indent=2, ensure_ascii=False)
        out.write("\n")
    else:
        out.write(human(path, report, content))
    return 1 if any(report.values()) else 0


def check_file(path: Path, env: Mapping[str, str] | None = None) -> Report:
    """The report of ``path`` (raises :class:`Unreadable`)."""
    return build_report(read(path), os.environ if env is None else env)


def human(path: Path, report: Report, content: _Content) -> str:
    """The report for people: each section that lists something, with its count and its fix."""
    lines = [f"upgrade-check of {path}: what 3.0 does otherwise"]
    for name in ORDER:
        entries = report[name]
        if not entries:
            continue
        lines += ["", f"{name} ({len(entries)}): {TITLES[name]}"]
        lines += [f"  {_line(name, entry)}" for entry in entries]
        lines.append(f"  Fix: {FIXES[name]}")
    if not any(report.values()):
        lines += ["", "Nothing to change: every section is empty."]
    if content.records and content.rules:
        lines += [
            "",
            (
                "Step 3 of the upgrade: the first API of 3.0 signs the rules of the config topic "
                "only with PATTERNSTUDIO_API_RULES_SIGN_UNSIGNED=once, for that one start "
                "(docs/high-availability.md, Upgrade from 2.1)."
            ),
        ]
    if not content.records:
        lines += [
            "",
            (
                "Not checked: the webhooks of a config topic, which a database or an export of "
                "2.x does not hold. Give the records of the config topic to check their URLs "
                "(patternstudio.api.upgrade_check)."
            ),
        ]
    return "\n".join(lines) + "\n"


def _line(name: str, entry: Mapping[str, Any]) -> str:
    if name == "broken":
        return f"{entry['rule']}: {entry['reason']}"
    if name == "numeric_comparisons":
        return f"{entry['rule']}: {', '.join(entry['fields'])}"
    if name == "regex_meaning":
        return f"{entry['rule']}: {json.dumps(entry['pattern'])} uses {' '.join(entry['classes'])}"
    if name == "windows_every_event":
        return f"{entry['rule']}: {', '.join(entry['windows'])}"
    if name == "run_bound_default":
        return f"{entry['rule']}: step {', '.join(entry['steps'])}"
    if name == "bare_tokens":
        return f"{entry['token']}: {', '.join(entry['reasons'])}"
    if name == "http_webhooks":
        return f"{entry['webhook']}: http://{entry['host']}"
    return f"{entry['setting']}: {entry['reason']}"


# -- the report -----------------------------------------------------------------------------------
def build_report(content: _Content, env: Mapping[str, str]) -> Report:
    report: Report = {name: [] for name in ORDER}
    for rule_id in sorted(content.rules):
        _rule(rule_id, content.rules[rule_id], report)
    report["bare_tokens"] = _tokens(env)
    if env.get("PATTERNSTUDIO_API_WEBHOOK_ALLOW_HTTP", "").strip().lower() not in _TRUE:
        for webhook_id in sorted(content.webhooks):
            host = _plain_host(content.webhooks[webhook_id])
            if host is not None:
                report["http_webhooks"].append({"webhook": webhook_id, "host": host})
    for name in sorted(GONE):
        if env.get(name, "").strip():
            report["settings_gone"].append({"setting": name, "reason": GONE[name]})
    return report


def _rule(rule_id: str, document: Any, report: Report) -> None:
    try:
        upgrade(document)
    except UpgradeError as exc:
        report["broken"].append({"rule": rule_id, "reason": exc.reason})
        return
    if document.get("ir_version") != 2:  # written by 3.0: nothing of 2.x to tell
        return
    nodes = list(_nodes(document.get("pattern")))
    fields = sorted({str(n["field"]) for n in nodes if _compares_numbers(n)})
    if fields:
        report["numeric_comparisons"].append({"rule": rule_id, "fields": fields})
    patterns = [n["value"] for n in nodes if n.get("kind") == "cmp" and n.get("op") == "regex"]
    for pattern in dict.fromkeys(p for p in patterns if isinstance(p, str)):
        classes = regex_classes(pattern)
        if classes:
            report["regex_meaning"].append(
                {"rule": rule_id, "pattern": pattern, "classes": classes}
            )
    windows = sorted({str(n["window"]["type"]) for n in nodes if _closes(n)})
    if windows:
        report["windows_every_event"].append({"rule": rule_id, "windows": windows})
    steps = [name for n in nodes for name in _unbounded_steps(n)]
    if steps:
        report["run_bound_default"].append(
            {"rule": rule_id, "steps": steps, "max_run_events": DEFAULT_MAX_RUN_EVENTS}
        )


def _nodes(node: Any) -> Iterator[dict[str, Any]]:
    """Every object of a document that has a ``kind``: pattern nodes and conditions."""
    stack = [node]
    while stack:
        current = stack.pop()
        if isinstance(current, dict):
            if "kind" in current:
                yield current
            stack.extend(current.values())
        elif isinstance(current, list):
            stack.extend(current)


def _number(value: Any, *, booleans: bool = False) -> bool:
    if isinstance(value, bool):
        return booleans
    return isinstance(value, int | float)


def _compares_numbers(node: Mapping[str, Any]) -> bool:
    kind, op, value = node.get("kind"), node.get("op"), node.get("value")
    if not isinstance(node.get("field"), str):
        return False
    if kind == "window":
        return node.get("agg") not in _FIELDLESS
    if kind != "cmp":
        return False
    if op in _ORDERED:
        return _number(value)
    if op == "between":
        return isinstance(value, list) and any(_number(v) for v in value)
    if op in ("==", "!="):
        return _number(value, booleans=True)
    if op == "in":
        return isinstance(value, list) and any(_number(v, booleans=True) for v in value)
    return False


def _closes(node: Mapping[str, Any]) -> bool:
    spec = node.get("window")
    return (
        node.get("kind") == "window"
        and isinstance(spec, dict)
        and spec.get("type")
        in (
            "tumbling",
            "session",
        )
    )


def _unbounded_steps(node: Mapping[str, Any]) -> list[str]:
    steps = node.get("steps") if node.get("kind") == "sequence" else None
    out: list[str] = []
    for n, step in enumerate(steps if isinstance(steps, list) else [], 1):
        quantifier = step.get("quantifier") if isinstance(step, dict) else None
        if isinstance(quantifier, dict) and "max" in quantifier and quantifier["max"] is None:
            event = step.get("event")
            alias = event.get("alias") if isinstance(event, dict) else None
            out.append(str(alias) if alias else f"#{n}")
    return out


def regex_classes(pattern: str) -> list[str]:
    """The constructs of ``pattern`` whose meaning differs between Python ``re`` and RE2, sorted
    (``regex_meaning``)."""
    found: set[str] = set()
    multiline = _MULTILINE.search(pattern) is not None
    i, n, in_class = 0, len(pattern), False
    while i < n:
        c = pattern[i]
        if c == "\\" and i + 1 < n:
            escaped = pattern[i + 1]
            # in a set, \b is a backspace in both
            if escaped in _ASCII_CLASSES and not (in_class and escaped in "bB"):
                found.add("\\" + escaped)
            i += 2
            continue
        if in_class:
            posix = _POSIX.match(pattern, i)
            if posix is not None:
                found.add(f"[{posix.group()}]")
                i = posix.end()
                continue
            if c == "]":
                in_class = False
            i += 1
            continue
        if c == "[":
            in_class = True
            i += 1
            if pattern.startswith("^", i):
                i += 1
            if pattern.startswith("]", i):  # a ] first in a set is itself
                i += 1
            continue
        if c == "$" and not multiline:
            found.add("$")
        i += 1
    return sorted(found)


def _tokens(env: Mapping[str, str]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    variable = "PATTERNSTUDIO_API_TOKENS"
    parts: list[tuple[str, Literal["env", "file"]]] = [(env.get(variable, ""), "env")]
    for where, reasons in upgrade_notes(parts[0][0], "env"):
        out.append({"token": f"{variable} {where}", "reasons": reasons})
    places = [variable]
    variable += "_FILE"
    path = env.get(variable, "").strip()
    if path:
        try:
            text = Path(path).read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError):
            out.append({"token": variable, "reasons": ["unreadable"]})
            return out
        parts.append((text, "file"))
        places.append(variable)
        for where, reasons in upgrade_notes(text, "file"):
            out.append({"token": f"{variable} {where}", "reasons": reasons})
    if refused_together(parts):  # two tokens with one name or one secret
        out.append({"token": " and ".join(places), "reasons": ["refused_together"]})
    return out


def _plain_host(url: str | None) -> str | None:
    """The host (and port) of an ``http://`` URL that is not loopback; else ``None``."""
    if url is None:
        return None
    try:
        parts = urlsplit(url.strip())
        host, port = parts.hostname or "", parts.port
    except ValueError:
        return None
    if parts.scheme.lower() != "http":
        return None
    name = host.removesuffix(".").lower()
    if name == "localhost" or name.endswith(".localhost"):
        return None
    try:
        address = ipaddress.ip_address(name)
    except ValueError:
        address = None
    if address is not None and address.is_loopback:
        return None
    shown = f"[{host}]" if ":" in host else host
    return shown if port is None else f"{shown}:{port}"


# -- reading --------------------------------------------------------------------------------------
def read(path: Path) -> _Content:
    """What ``path`` holds; raises :class:`Unreadable`. Never writes."""
    try:
        with path.open("rb") as f:
            head = f.read(len(_SQLITE))
    except OSError as exc:
        raise Unreadable(f"{path} cannot be read: {exc.strerror or type(exc).__name__}") from None
    if head == _SQLITE:
        return _read_database(path)
    return _read_records(path)


def _read_database(path: Path) -> _Content:
    real = path.resolve()
    companions = [real.with_name(real.name + s) for s in ("-wal", "-journal")]
    changed = [c for c in companions if c.exists() and c.stat().st_size > 0]
    try:
        if not changed:
            conn = sqlite3.connect(real.as_uri() + "?mode=ro&immutable=1", uri=True)
            try:
                return _content_of(conn, path)
            finally:
                conn.close()
        with tempfile.TemporaryDirectory(prefix="patternstudio-upgrade-check-") as folder:
            copy = Path(folder) / "copy.db"
            shutil.copyfile(real, copy)
            for companion in changed:
                shutil.copyfile(companion, Path(f"{copy}{companion.name[len(real.name) :]}"))
            conn = sqlite3.connect(str(copy))
            try:
                return _content_of(conn, path)
            finally:
                conn.close()
    except sqlite3.Error as exc:
        raise Unreadable(f"{path} cannot be read: {type(exc).__name__}: {exc}") from None
    except OSError as exc:
        raise Unreadable(f"{path} cannot be read: {exc.strerror or type(exc).__name__}") from None


def _content_of(conn: sqlite3.Connection, path: Path) -> _Content:
    tables = {str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    if "rules" not in tables:
        raise Unreadable(f"{path} is no database of PatternStudio rules")
    content = _Content()
    for rule_id, text in conn.execute("SELECT id, rule_json FROM rules ORDER BY id"):
        content.rules[str(rule_id)] = _json(str(text))
    if "webhooks" in tables:  # of 3.0: the URL is sealed
        for webhook_id, record in conn.execute("SELECT id, record FROM webhooks"):
            value = _json(str(record))
            url = value.get("url") if isinstance(value, dict) else None
            content.webhooks[str(webhook_id)] = url if isinstance(url, str) else None
    return content


def _json(text: str) -> Any:
    try:
        return json.loads(text)
    except (ValueError, RecursionError):
        return None  # upgrade names it: invalid_rule


def _read_records(path: Path) -> _Content:
    newest: dict[str, Any] = {}
    try:
        text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise Unreadable(f"{path} cannot be read: {type(exc).__name__}") from None
    for n, line in enumerate(text.splitlines(), 1):
        if not line.strip():
            continue
        try:
            key, value = _record(line)
        except (ValueError, TypeError, KeyError, RecursionError):
            raise Unreadable(
                f"{path}: line {n} is no record of a config topic: neither a SQLite file nor JSON "
                'lines {"key": ..., "value": ...} or KEY<TAB>VALUE'
            ) from None
        newest[json.dumps(key)] = value
    if not newest:
        raise Unreadable(f"{path} holds no record of a config topic, and is no SQLite file")
    content = _Content(records=True)
    for text_key, value in newest.items():
        key = json.loads(text_key)
        if value is None or len(key) != 2:
            continue
        kind, item = key
        if kind == "rule" and isinstance(value, dict):
            content.rules[str(item)] = value.get("document")
        elif kind == "webhook" and isinstance(value, dict):
            url = value.get("url")  # format 1: in plain text; format 2: sealed
            content.webhooks[str(item)] = url if isinstance(url, str) else None
    return content


def _record(line: str) -> tuple[list[Any], Any]:
    if line.lstrip().startswith("{"):
        found = json.loads(line)
        key_text, value_text = found["key"], found.get("value")
    else:
        key_text, _, value_text = line.partition("\t")
        value_text = None if value_text.strip() in ("", "null") else value_text
    key = json.loads(key_text)
    if not isinstance(key, list) or not key:
        raise ValueError("a key is a JSON array")
    return key, None if value_text is None else json.loads(value_text)

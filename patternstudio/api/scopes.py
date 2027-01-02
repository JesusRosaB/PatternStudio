"""Token scopes (design R14): the syntax of the tokens and the scope each route needs.

``PATTERNSTUDIO_API_TOKENS`` holds items separated by commas, ``PATTERNSTUDIO_API_TOKENS_FILE``
one item per line (blank lines and lines that start with ``#`` are left out). An item is
``name:scope+scope:secret``; the secret is all that follows the second ``:``, so it may hold
``:``. An item without ``:`` is a token as 2.1 wrote it: it gets ``admin`` (decision D4), and the
start log says once that such tokens exist.

Only the standard library is imported at the top: the settings use this module, and the command
line reads them before it knows whether the ``api`` extra is installed.

Errors name the variable, the place of the item and its name, never the secret. A part that could
be a piece of a secret (a 2.1 token with ``:`` in it) is not repeated either.

The scope of a route is looked up in :data:`ROUTE_SCOPES` by the auth middleware before the body
is read. A route that has no entry needs ``admin``, and a test fails until it has one.
"""

from __future__ import annotations

import hashlib
import logging
import os
import re
import stat
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal, get_args

if TYPE_CHECKING:
    from starlette.routing import BaseRoute

    from patternstudio.api.errors import ApiError

log = logging.getLogger("patternstudio.api")

Scope = Literal["read", "ingest", "write", "metrics", "admin"]
SCOPES: tuple[Scope, ...] = get_args(Scope)
SYNTAX = "name:scope+scope:secret"
MIN_SECRET_CHARS = 16  # shorter ones only give a warning
_NAME = re.compile(r"[A-Za-z0-9_.-]{1,64}")
_SHOWN_SCOPE = re.compile(r"[a-z]{1,20}")  # an unknown scope like this is a typo, not a secret

# Routes without a scope: those that need no token at all, and ``whoami`` (any valid token, P12).
OPEN_ROUTES: frozenset[tuple[str, str]] = frozenset(
    {("GET", "/v2/health"), *((m, "/v2/ready") for m in ("GET", "HEAD", "OPTIONS"))}
)
CONSOLE_ROUTES: frozenset[tuple[str, str]] = frozenset(
    (m, p) for m in ("GET", "HEAD") for p in ("/", "/ui", "/ui/{path}")
)
ANY_TOKEN: frozenset[tuple[str, str]] = frozenset({("GET", "/v2/whoami")})

_READ: Scope = "read"
_WRITE: Scope = "write"
ROUTE_SCOPES: Mapping[tuple[str, str], Scope | None] = {
    **dict.fromkeys(OPEN_ROUTES | CONSOLE_ROUTES | ANY_TOKEN),
    # rules
    ("POST", "/v2/rules"): _WRITE,
    ("GET", "/v2/rules"): _READ,
    ("GET", "/v2/rules/{rule_id}"): _READ,
    ("PUT", "/v2/rules/{rule_id}"): _WRITE,
    ("DELETE", "/v2/rules/{rule_id}"): _WRITE,
    ("POST", "/v2/rules/{rule_id}/enable"): _WRITE,
    ("POST", "/v2/rules/{rule_id}/disable"): _WRITE,
    ("GET", "/v2/rules/{rule_id}/versions"): _READ,
    ("GET", "/v2/rules/{rule_id}/versions/{version}"): _READ,
    ("POST", "/v2/rules/{rule_id}/versions/{version}/restore"): _WRITE,
    ("GET", "/v2/rules/{rule_id}/explain"): _READ,
    ("POST", "/v2/explain"): _READ,
    ("POST", "/v2/rules/validate"): _READ,
    ("POST", "/v2/dry-run"): _READ,
    ("GET", "/v2/templates"): _READ,
    # streams
    ("GET", "/v2/streams"): _READ,
    ("GET", "/v2/streams/{name}"): _READ,
    ("PUT", "/v2/streams/{name}"): _WRITE,
    ("DELETE", "/v2/streams/{name}"): _WRITE,
    # webhooks (their secrets are never shown)
    ("POST", "/v2/webhooks"): _WRITE,
    ("GET", "/v2/webhooks"): _READ,
    ("GET", "/v2/webhooks/{webhook_id}"): _READ,
    ("DELETE", "/v2/webhooks/{webhook_id}"): _WRITE,
    ("POST", "/v2/webhooks/{webhook_id}/secret"): "admin",  # P12
    # events and alerts
    ("POST", "/v2/events"): "ingest",
    ("POST", "/v2/events/{stream}"): "ingest",
    ("GET", "/v2/alerts"): _READ,
    ("GET", "/v2/alerts/stream"): _READ,
    # NL generation costs money
    ("POST", "/v2/ai-generate"): _WRITE,
    ("GET", "/v2/metrics"): "metrics",
}
UNLISTED: Scope = "admin"  # what a route without an entry needs


def digest(secret: str) -> bytes:
    return hashlib.sha256(secret.encode("utf-8")).digest()


def token_id(token_digest: bytes) -> str:
    return token_digest.hex()[:8]


@dataclass(frozen=True)
class Token:
    name: str
    scopes: frozenset[Scope]
    digest: bytes = field(repr=False)
    bare: bool = False  # written as in 2.1: no name and no scopes


def allows(scopes: Iterable[str], scope: Scope) -> bool:
    """Whether a token with ``scopes`` may do what needs ``scope``: ``admin`` implies every one."""
    held = frozenset(scopes)
    return scope in held or "admin" in held


def forbidden(scope: Scope) -> ApiError:
    from patternstudio.api.errors import ApiError  # the settings import this module without it

    return ApiError(403, "forbidden", f"this token lacks the scope {scope}", {"scope": scope})


def require(scope: Scope) -> Callable[[Any], None]:
    """FastAPI dependency: the token checked by the auth middleware must allow ``scope``."""
    if scope not in SCOPES:
        raise ValueError(f"unknown scope {scope!r}")

    def check(request: Any) -> None:
        held = getattr(request.state, "token_scopes", None)
        if held is None:
            from patternstudio.api.auth import unauthorized

            raise unauthorized()
        if not allows(held, scope):
            raise forbidden(scope)

    return check


def _parse_item(item: str, where: str) -> Token:
    if ":" not in item:
        whole = digest(item)
        return Token(token_id(whole), frozenset({"admin"}), whole, bare=True)
    name, sep, rest = item.partition(":")
    listed, sep, secret = rest.partition(":")
    if not sep:
        raise ValueError(f"{where}: write it as {SYNTAX}, or as a token without ':'")
    if not _NAME.fullmatch(name):
        raise ValueError(f"{where}: the name must be 1-64 characters of A-Z a-z 0-9 . _ -")
    # until the scopes are known good, the item may be a 2.1 token with ":": its name is not shown
    scopes: set[Scope] = set()
    for part in listed.split("+"):
        if part not in SCOPES:
            if not part:
                raise ValueError(f"{where}: a scope is empty; give one or more of {_choices()}")
            shown = repr(part) if _SHOWN_SCOPE.fullmatch(part) else "a scope"
            raise ValueError(f"{where}: unknown scope {shown}; the scopes are {_choices()}")
        scopes.add(part)
    if not secret:
        raise ValueError(f"{where}: the secret is empty")
    return Token(name, frozenset(scopes), digest(secret))


def _choices() -> str:
    return ", ".join(SCOPES)


def _items(text: str, source: Literal["env", "file"]) -> list[tuple[str, str]]:
    """``(where, item)`` of each item that is not empty, in order."""
    if source == "env":
        parts = enumerate(text.split(","), 1)
        return [(f"item {n}", p.strip()) for n, p in parts if p.strip()]
    lines = enumerate(text.splitlines(), 1)
    return [(f"line {n}", s) for n, line in lines if (s := line.strip()) and not s.startswith("#")]


def check_tokens(tokens: Iterable[Token]) -> tuple[Token, ...]:
    """Refuse two tokens with one name or one secret; the same bare token twice counts once."""
    out: list[Token] = []
    by_name: dict[str, Token] = {}
    by_digest: dict[bytes, Token] = {}
    for token in tokens:
        if token.bare and by_digest.get(token.digest) == token:
            continue
        named = by_name.get(token.name)
        if named is not None and not (named.bare or token.bare):
            raise ValueError(f"two tokens are named {token.name!r}")
        if named is not None:  # the name of a token without one is its id
            raise ValueError(
                f"the name {token.name!r} is the id of a token without a name: choose another"
            )
        other = by_digest.get(token.digest)
        if other is not None:
            names = " and ".join(
                "a token without a name" if t.bare else repr(t.name) for t in (other, token)
            )
            raise ValueError(f"tokens {names} have the same secret")
        by_name[token.name] = token
        by_digest[token.digest] = token
        out.append(token)
    return tuple(out)


def parse_tokens(text: str, *, source: Literal["env", "file"]) -> tuple[Token, ...]:
    """The tokens of a variable (``env``, comma separated) or of a file (one per line)."""
    return check_tokens(_parse_item(item, where) for where, item in _items(text, source))


def token_items(text: str, source: Literal["env", "file"]) -> tuple[str, ...]:
    """The items of ``text`` as :class:`~patternstudio.api.settings.Settings` keeps them."""
    return tuple(item for _, item in _items(text, source))


def tokens_of(items: Iterable[str]) -> tuple[Token, ...]:
    """The tokens of the items of the settings (each one already a single item)."""
    return check_tokens(_parse_item(item, f"item {n}") for n, item in enumerate(items, 1))


def short_secrets(items: Iterable[str]) -> tuple[int, int]:
    """How many tokens without a name, and how many with one, have a secret of fewer than
    :data:`MIN_SECRET_CHARS` characters."""
    bare = named = 0
    for n, item in enumerate(items, 1):
        token = _parse_item(item, f"item {n}")
        secret = item if token.bare else item.split(":", 2)[2]
        if len(secret) < MIN_SECRET_CHARS:
            bare += token.bare
            named += not token.bare
    return bare, named


def upgrade_notes(text: str, source: Literal["env", "file"]) -> list[tuple[str, list[str]]]:
    """``(where, reasons)`` of each item of ``text`` that 2.1 took and 3.0 takes otherwise, for
    ``upgrade-check``: ``refused`` (3.0 does not start with it: a 2.1 token with ``:``),
    ``no_scopes`` (it gets ``admin``, D4) and ``short_secret`` (a named token with a short secret:
    perhaps a 2.1 token with ``:`` that now reads as name, scopes and secret). ``where`` is the
    place of the item, never a piece of it."""
    out: list[tuple[str, list[str]]] = []
    for where, item in _items(text, source):
        try:
            token = _parse_item(item, where)
        except ValueError:
            out.append((where, ["refused"]))
            continue
        reasons = ["no_scopes"] if token.bare else []
        secret = item if token.bare else item.split(":", 2)[2]
        if len(secret) < MIN_SECRET_CHARS:
            reasons.append("short_secret")
        if reasons:
            out.append((where, reasons))
    return out


def refused_together(parts: Iterable[tuple[str, Literal["env", "file"]]]) -> bool:
    """Whether the items of all ``parts`` that can be read, each one good alone, make the API refuse
    to start together: two tokens with one name or one secret (:func:`check_tokens`). For
    ``upgrade-check``; it names no token."""
    tokens: list[Token] = []
    for text, source in parts:
        for where, item in _items(text, source):
            try:
                tokens.append(_parse_item(item, where))
            except ValueError:
                continue  # listed as refused, alone
    try:
        check_tokens(tokens)
    except ValueError:
        return True
    return False


def read_token_file(path: str, variable: str) -> str:
    """The text of a token file; a file that others can read gives a warning (POSIX)."""
    try:
        with open(path, encoding="utf-8") as f:
            text = f.read()
            mode = os.fstat(f.fileno()).st_mode
    except (OSError, UnicodeDecodeError) as exc:
        raise ValueError(f"{variable} {path} cannot be read: {type(exc).__name__}") from None
    if os.name != "nt" and mode & (stat.S_IRGRP | stat.S_IROTH):
        log.warning("%s %s can be read by other users: chmod 600 it", variable, path)
    return text


def warn_of_tokens(items: Iterable[str]) -> None:
    """Warnings at start, each once and without any piece of a token: tokens without a name and
    scopes (D4), and named tokens with a short secret, which may be 2.1 tokens that held ":" and
    now read as name, scopes and the rest of the secret."""
    items = tuple(items)
    bare = sum(1 for t in tokens_of(items) if t.bare)
    if bare:
        log.warning(
            "%d token(s) without a name and scopes may do everything (admin): give each one a "
            "name and scopes, as name:read+write:token",
            bare,
        )
    _, named = short_secrets(items)
    if named:
        log.warning(
            "%d named token(s) have a secret shorter than %d characters: if a token came from 2.1 "
            "its meaning changed: see the upgrade notes",
            named,
            MIN_SECRET_CHARS,
        )


def flat_routes(routes: Iterable[BaseRoute]) -> Iterator[BaseRoute]:
    """The routes in the order the router tries them. Newer FastAPI versions keep an included
    router as one entry (``original_router``); the app includes its routers without a prefix,
    and the paths of their routes hold the router's own prefix."""
    for route in routes:
        inner = getattr(route, "original_router", None)
        if inner is not None:
            yield from flat_routes(inner.routes)
        else:
            yield route


def routes_of(app: Any) -> set[tuple[str, str]]:
    """``(method, path template)`` of every route of the app, the console's files included."""
    from starlette.routing import Mount, Route, WebSocketRoute

    out: set[tuple[str, str]] = set()
    for route in flat_routes(app.router.routes):
        if isinstance(route, Route):  # also FastAPI's APIRoute
            out.update((m, route.path_format) for m in route.methods or ())
        elif isinstance(route, Mount):
            out.update((m, route.path_format) for m in ("GET", "HEAD"))
        elif isinstance(route, WebSocketRoute):  # also FastAPI's APIWebSocketRoute
            out.add(("WEBSOCKET", route.path_format))
        else:  # a kind of route the table cannot name: the test of the table fails
            out.add(("?", repr(route)))
    return out

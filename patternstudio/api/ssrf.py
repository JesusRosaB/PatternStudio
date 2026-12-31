"""Where a webhook may connect to (defence against server-side request forgery).

Only globally routable addresses are allowed: loopback, private, link-local (cloud metadata),
shared, multicast, reserved and documentation ranges are refused, also when written as an
IPv4-mapped or NAT64 IPv6 address, and so are the names ``localhost``, ``*.localhost``,
``*.local`` and ``*.internal`` and the integer, hex, octal and short spellings of an IPv4 address.
A name is refused when **any** of its addresses is.

**DNS rebinding.** :func:`resolve_webhook_url` runs before every delivery attempt and returns the
addresses it checked; the transport connects to those, for http and https, and does not resolve
the name again. Proxies of the environment are ignored unless ``Settings.webhook_use_env_proxy`` is
set; such a proxy resolves the name itself, so it must refuse internal destinations.

**Plain HTTP (D5).** An ``http://`` URL is refused (:class:`HttpRefused`) unless every address it
goes to is a loopback address, or ``Settings.webhook_allow_http`` is set. That is checked on the
same addresses, before every attempt as well: a name that later points elsewhere is blocked.
"""

from __future__ import annotations

import ipaddress
import re
import socket
from collections.abc import Callable
from typing import Any

from patternstudio.runtime.webhook_http import PlainHttpRefused, Target, parse_target

# one message for both outcomes: it must not tell which internal names exist
_UNREACHABLE = "url host does not resolve to an allowed address"

HTTP_REFUSED = (
    "webhooks may use http:// only to a loopback address: use https://, or set "
    "PATTERNSTUDIO_API_WEBHOOK_ALLOW_HTTP=true"
)


class HttpRefused(PlainHttpRefused):
    """An ``http://`` URL beyond loopback without ``webhook_allow_http`` (D5)."""

    def __init__(self) -> None:
        super().__init__(HTTP_REFUSED)


Resolver = Callable[..., Any]
"""``socket.getaddrinfo`` or a stand-in with its signature and result."""

_NAMES = ("localhost", "local", "internal")
_NUMERIC_LABEL = re.compile(r"[0-9]+|0x[0-9a-f]*")
_GLOBAL_V6 = ipaddress.IPv6Network("2000::/3")
_NAT64 = ipaddress.IPv6Network("64:ff9b::/96")
# not (reliably) covered by ``is_global`` in every supported Python version
_BLOCKED = [
    ipaddress.ip_network(n)
    for n in ("192.0.0.0/24", "192.88.99.0/24", "2001::/23", "2001:db8::/32", "2002::/16")
    + ("3fff::/20",)
    + ("168.63.129.16/32",)  # public by its number, but the host agent inside an Azure VM
]


def _is_public(address: str) -> bool:
    try:
        ip = ipaddress.ip_address(address)
    except ValueError:
        return False
    if isinstance(ip, ipaddress.IPv6Address):
        if ip.ipv4_mapped is not None:
            ip = ip.ipv4_mapped
        elif ip in _NAT64:
            ip = ipaddress.IPv4Address(int(ip) & 0xFFFFFFFF)
        elif ip not in _GLOBAL_V6:
            return False
    if any(ip.version == net.version and ip in net for net in _BLOCKED):
        return False
    return ip.is_global and not (ip.is_multicast or ip.is_reserved or ip.is_unspecified)


def _check_host(host: str) -> bool:
    """Refuse a host that needs no DNS to judge; true when it is an (allowed) IP address."""
    host = host.removesuffix(".")
    labels = host.split(".")
    if ":" in host or _NUMERIC_LABEL.fullmatch(labels[-1]):
        # a last label that is a number means IPv4: ``ip_address`` takes only the canonical form
        if not _is_public(host):
            raise ValueError("url host is not an allowed address")
        return True
    if labels[-1] in _NAMES:
        raise ValueError("url host is a local name")
    return False


def _lookup(target: Target, resolver: Resolver) -> list[str]:
    try:
        infos = resolver(target.host, target.port, type=socket.SOCK_STREAM)
    except UnicodeError:  # an empty or overlong label
        raise ValueError("url has an invalid host or port") from None
    return list(dict.fromkeys(str(info[4][0]) for info in infos))


def _is_loopback(address: str) -> bool:
    """Of an address as the resolver gives it; never asks DNS (unlike ``tls.is_loopback``, which
    the command line uses for names)."""
    try:
        ip = ipaddress.ip_address(address.partition("%")[0])
    except ValueError:
        return False
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    return ip.is_loopback


def _all_loopback(addresses: list[str]) -> bool:
    return bool(addresses) and all(_is_loopback(a) for a in addresses)


def _check_plain(target: Target) -> bool:
    """Of an ``http://`` URL: ``HttpRefused`` for an address that is not loopback; true when the
    host is an address (no DNS needed)."""
    host = target.host.removesuffix(".")
    if ":" in host or _NUMERIC_LABEL.fullmatch(host.split(".")[-1]):
        if not _all_loopback([host]):  # before the address checks: say why
            raise HttpRefused
        return True
    return False


def resolve_webhook_url(
    url: str,
    *,
    allow_private: bool,
    allow_http: bool = False,
    resolver: Resolver = socket.getaddrinfo,
) -> list[str]:
    """The addresses ``url`` may be sent to; ``ValueError`` when refused (:class:`HttpRefused`
    for plain HTTP), ``OSError`` when its host cannot be resolved right now. ``allow_private``
    skips the address checks, ``allow_http`` the one of plain HTTP."""
    target = parse_target(url)
    plain = target.scheme == "http" and not allow_http
    if plain:
        _check_plain(target)
    if allow_private:
        addresses = _lookup(target, resolver)
    elif _check_host(target.host):
        addresses = [target.host.removesuffix(".")]
    else:
        addresses = _lookup(target, resolver)
        if not addresses or not all(_is_public(a) for a in addresses):
            raise ValueError(_UNREACHABLE)
    if plain and not _all_loopback(addresses):
        raise HttpRefused
    return addresses


def validate_webhook_url(
    url: str,
    *,
    allow_private: bool,
    allow_http: bool = False,
    resolver: Resolver = socket.getaddrinfo,
) -> None:
    """Check a URL at registration; ``ValueError(reason)`` never quotes the URL or an address.

    With ``allow_private`` only the syntax is checked and nothing is resolved, except the name of
    an ``http://`` URL without ``allow_http``: it must be loopback."""
    if allow_private:
        target = parse_target(url)
        if target.scheme == "https" or allow_http or _check_plain(target):
            return
    try:
        resolve_webhook_url(
            url, allow_private=allow_private, allow_http=allow_http, resolver=resolver
        )
    except OSError:
        if allow_private:  # nobody can tell that it is loopback
            raise HttpRefused from None
        raise ValueError(_UNREACHABLE) from None

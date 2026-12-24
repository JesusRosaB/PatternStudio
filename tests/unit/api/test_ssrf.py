from __future__ import annotations

import socket
from typing import Any

import pytest

from patternstudio.api.ssrf import resolve_webhook_url, validate_webhook_url


def resolver(*ips: str) -> Any:
    def _resolve(host: str, port: Any, *args: Any, **kw: Any) -> list[Any]:
        return [
            (socket.AF_INET6 if ":" in ip else socket.AF_INET, socket.SOCK_STREAM, 6, "", (ip, 1))
            for ip in ips
        ]

    return _resolve


PUBLIC = resolver("93.184.216.34")


def unused(*args: Any, **kw: Any) -> Any:
    raise AssertionError("the resolver must not be called")


@pytest.mark.parametrize(
    "host",
    [
        "127.0.0.1",
        "127.9.9.9",
        "169.254.169.254",
        "168.63.129.16",  # Azure's host agent
        "10.0.0.1",
        "192.168.1.1",
        "172.16.0.1",
        "0.0.0.0",
        "100.100.100.200",
        "192.0.0.192",
        "224.0.0.1",
        "240.0.0.1",
        "255.255.255.255",
        "[::1]",
        "[::]",
        "[fe80::1]",
        "[fe80::1%25eth0]",
        "[fc00::1]",
        "[fd00:ec2::254]",
        "[ff02::1]",
        "[::ffff:127.0.0.1]",
        "[::ffff:a00:1]",
        "[::127.0.0.1]",
        "[64:ff9b::7f00:1]",
        "[64:ff9b:1::1]",
        "[2002:7f00:1::]",
        "[2001:0:1::1]",
        "2130706433",
        "0x7f000001",
        "0x7f.1",
        "0177.0.0.1",
        "127.1",
        "127.0.0.1.",
        "localhost",
        "LOCALHOST",
        "localhost.",
        "foo.localhost",
        "printer.local",
        "metadata.google.internal",
        "user:pw@example.com",
    ],
)
def test_webhook_url_ssrf_private_ranges_rejected(host: str) -> None:
    with pytest.raises(ValueError):
        validate_webhook_url(f"http://{host}/x", allow_private=False, resolver=unused)
    with pytest.raises(ValueError):
        resolve_webhook_url(f"http://{host}/x", allow_private=False, resolver=unused)


def test_ipv4_mapped_as_a_bare_host_rejected() -> None:
    with pytest.raises(ValueError):
        validate_webhook_url("http://::ffff:127.0.0.1/", allow_private=False, resolver=unused)


@pytest.mark.parametrize(
    "ips",
    [
        ("10.0.0.1",),
        ("93.184.216.34", "10.0.0.1"),
        ("93.184.216.34", "::1"),
        ("::ffff:10.0.0.1",),
        ("fe80::1%3",),
        ("not-an-ip",),
        (),
    ],
)
def test_names_with_any_private_address_rejected(ips: tuple[str, ...]) -> None:
    with pytest.raises(ValueError) as err:
        validate_webhook_url("https://a.example/", allow_private=False, resolver=resolver(*ips))
    assert "10.0.0.1" not in str(err.value)  # no internal DNS answers in the error


@pytest.mark.parametrize("url", ["ftp://a.example/", "http://", "http://a.example:0/", "//a"])
def test_url_syntax_checked_even_when_private_is_allowed(url: str) -> None:
    with pytest.raises(ValueError):
        validate_webhook_url(url, allow_private=True, resolver=PUBLIC)


def test_public_targets_accepted_and_addresses_returned() -> None:
    validate_webhook_url("https://a.example:8443/x?y", allow_private=False, resolver=PUBLIC)
    both = resolver("93.184.216.34", "2606:2800:220:1::1", "93.184.216.34", "64:ff9b::808:808")
    assert resolve_webhook_url("http://a.example/", allow_private=False, resolver=both) == [
        "93.184.216.34",
        "2606:2800:220:1::1",
        "64:ff9b::808:808",
    ]
    assert resolve_webhook_url("http://8.8.8.8/", allow_private=False, resolver=unused) == [
        "8.8.8.8"
    ]


def test_allow_private_skips_the_address_checks_only() -> None:
    validate_webhook_url("http://127.0.0.1:9/", allow_private=True, resolver=unused)
    validate_webhook_url("http://localhost:9/", allow_private=True, resolver=unused)
    got = resolve_webhook_url(
        "http://localhost/", allow_private=True, resolver=resolver("127.0.0.1")
    )
    assert got == ["127.0.0.1"]
    with pytest.raises(ValueError):
        validate_webhook_url("http://u:p@localhost/", allow_private=True, resolver=unused)


def test_name_that_cannot_be_encoded_is_invalid() -> None:
    with pytest.raises(ValueError, match="invalid host"):
        validate_webhook_url(f"http://{'a' * 64}.example/", allow_private=False)


def test_unresolvable_name_is_invalid_at_registration_and_transient_at_send() -> None:
    def fail(*args: Any, **kw: Any) -> Any:
        raise socket.gaierror("no such host")

    messages = []
    for resolve in (fail, resolver("10.0.0.1"), resolver()):
        with pytest.raises(ValueError, match="resolve") as err:
            validate_webhook_url("http://a.example/", allow_private=False, resolver=resolve)
        messages.append(str(err.value))
    assert len(set(messages)) == 1  # does not tell which internal names exist
    with pytest.raises(OSError):
        resolve_webhook_url("http://a.example/", allow_private=False, resolver=fail)

"""The stream of a record of a shared topic (header, body field, default)."""

from __future__ import annotations

from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from patternstudio.api import streams as api_streams
from patternstudio.runtime import streams
from patternstudio.runtime.contracts import Headers
from patternstudio.runtime.decode import DecodeError
from patternstudio.runtime.streams import (
    STREAM_HEADER,
    STREAM_NAME_RE,
    SharedTopic,
    record_stream,
)

PLAIN = SharedTopic()
FIELD = SharedTopic(default="other", field="kind")


def header(value: bytes | None) -> tuple[str, bytes | None]:
    return (STREAM_HEADER, value)


def of(headers: Headers, event: dict[str, Any], shared: SharedTopic = FIELD) -> str:
    return record_stream(headers, event, shared, unreadable=False)


def test_the_name_rule_is_the_one_of_the_api() -> None:
    assert STREAM_HEADER == "patternstudio-stream"
    assert STREAM_NAME_RE.pattern == r"[A-Za-z0-9_.-]{1,64}"
    assert api_streams.STREAM_NAME_RE is STREAM_NAME_RE


@pytest.mark.parametrize("default", ["", "bad name", "a" * 65, "temp\n"])
def test_an_invalid_default_stream_is_refused(default: str) -> None:
    with pytest.raises(ValueError, match="default stream"):
        SharedTopic(default)


def test_the_header_names_the_stream() -> None:
    assert of((header(b"order"),), {}, PLAIN) == "order"


def test_a_name_of_64_characters_is_accepted() -> None:
    assert of((header(b"a" * 64),), {}) == "a" * 64


def test_without_a_header_the_record_belongs_to_the_default_stream() -> None:
    assert of((), {}, PLAIN) == "default"
    assert of((("other-header", b"order"),), {"kind": "order"}, SharedTopic("temps")) == "temps"


def test_the_field_names_the_stream() -> None:
    assert of((), {"kind": "order"}) == "order"


def test_the_header_wins_and_the_field_stays_in_the_event() -> None:
    event = {"kind": "payment"}
    assert of((header(b"order"),), event) == "order"
    assert event == {"kind": "payment"}
    assert of((header(b"order"),), {"kind": 3}) == "order"


def test_a_missing_field_gives_the_default_stream() -> None:
    assert of((), {"type": "order"}) == "other"


def test_the_same_header_value_twice_is_accepted() -> None:
    assert of((header(b"order"), header(b"order")), {}) == "order"


@pytest.mark.parametrize(
    "headers",
    [
        (header(b"bad name"),),
        (header(b"order\n"),),
        (header(b"a" * 65),),
        (header(b"\xff\xfe"),),
        (header(b""),),
        (header(None),),
        (header(b"order"), header(b"payment")),
        (header(b"order"), header(None)),
    ],
    ids=["characters", "newline", "65", "not-utf8", "empty", "none", "two", "value-and-none"],
)
def test_an_invalid_header_is_refused(headers: Headers) -> None:
    with pytest.raises(DecodeError, match=STREAM_HEADER):
        of(headers, {"kind": "order"})


@pytest.mark.parametrize("value", [3, {"a": 1}, None, "", "bad name", "a" * 65])
def test_an_invalid_field_is_refused(value: Any) -> None:
    with pytest.raises(DecodeError, match="'kind'"):
        of((), {"kind": value})


def test_the_reason_of_a_huge_name_is_short() -> None:
    with pytest.raises(DecodeError) as exc:
        of((header(b"x" * 100_000),), {})
    assert len(exc.value.reason) < 200


@pytest.mark.parametrize("shared", [PLAIN, FIELD])
def test_unreadable_headers_never_give_a_stream(shared: SharedTopic) -> None:
    with pytest.raises(DecodeError, match="headers"):
        record_stream((), {"kind": "order"}, shared, unreadable=True)


def _answer(headers: Headers, event: dict[str, Any], unreadable: bool) -> str:
    try:
        return record_stream(headers, event, FIELD, unreadable=unreadable)
    except DecodeError as exc:
        return f"refused: {exc.reason}"


_VALUES = st.sampled_from([b"orders", b"pagos.v2", b"", b"bad name", b"\xff", b"x" * 65, None])


@given(
    records=st.lists(
        st.tuples(
            st.lists(st.tuples(st.sampled_from([STREAM_HEADER, "other"]), _VALUES), max_size=3),
            st.sampled_from([{}, {"kind": "order"}, {"kind": 7}]),
            st.booleans(),
        ),
        max_size=20,
    )
)
def test_names_seen_before_give_the_answer_of_the_first_time(
    records: list[tuple[list[tuple[str, bytes | None]], dict[str, Any], bool]],
) -> None:
    """Also for headers that the shortcut does not take: several, an invalid name, unreadable."""
    for headers, event, unreadable in records:
        later = _answer(tuple(headers), event, unreadable)
        streams._known.clear()
        assert _answer(tuple(headers), event, unreadable) == later


def test_the_names_seen_before_are_bounded(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(streams, "_known", {})
    for n in range(streams.MAX_KNOWN_NAMES + 10):
        assert of((header(f"s{n}".encode()),), {}) == f"s{n}"
    assert len(streams._known) == streams.MAX_KNOWN_NAMES
    assert of((header(b"s5"),), {}) == "s5"

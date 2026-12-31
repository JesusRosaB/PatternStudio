"""``event_timestamp``: the timestamp rule shared by the worker and the API."""

from __future__ import annotations

import json
from typing import Any

import pytest

from patternstudio.runtime.contracts import Record
from patternstudio.runtime.decode import DecodeError, decode_record, event_timestamp


def test_field_wins_over_default_and_floats_truncate_toward_zero() -> None:
    assert event_timestamp({"timestamp": 1234}, 9) == 1234
    assert event_timestamp({"timestamp": -1.9}, 9) == -1
    ts = event_timestamp({"timestamp": 1500.9}, 9)
    assert ts == 1500 and type(ts) is int


def test_default_only_when_field_is_absent() -> None:
    assert event_timestamp({"t": 1}, 99) == 99
    with pytest.raises(DecodeError):
        event_timestamp({"timestamp": None}, 99)


@pytest.mark.parametrize(
    "value", [True, "123", None, [], {}, 2**63, -(2**63) - 1, 1e300, float("nan"), float("inf")]
)
def test_bad_values_raise_decode_error(value: Any) -> None:
    with pytest.raises(DecodeError) as exc:
        event_timestamp({"timestamp": value}, 0)
    assert "timestamp" in exc.value.reason


@pytest.mark.parametrize("event", [{"timestamp": 5}, {"a": 1}, {"timestamp": "x"}])
def test_decode_record_agrees_with_helper(event: dict[str, Any]) -> None:
    rec = Record("t", 0, 0, None, json.dumps(event).encode(), 77)
    try:
        expected = event_timestamp(event, 77)
    except DecodeError as exc:
        with pytest.raises(DecodeError) as got:
            decode_record(rec)
        assert got.value.reason == exc.reason
    else:
        assert decode_record(rec) == (event, expected)

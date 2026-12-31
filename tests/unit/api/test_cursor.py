from __future__ import annotations

import pytest
from hypothesis import given
from hypothesis import strategies as st

from patternstudio.api.cursor import MAX_LENGTH, Cursor

ID = "Lhq-z_VxQ0mT5Wn3cR7aBg"


def test_the_text_of_a_cursor() -> None:
    assert Cursor(ID, (120, 88, 301)).encode() == f"v1.{ID}.120-88-301"
    assert Cursor.parse(f"v1.{ID}.120-88-301") == Cursor(ID, (120, 88, 301))


@given(
    st.text("abcXYZ019_-", min_size=1, max_size=64),
    st.lists(st.integers(0, 2**63 - 1), min_size=1, max_size=40),
)
def test_round_trip(topic_id: str, offsets: list[int]) -> None:
    cursor = Cursor(topic_id, tuple(offsets))
    assert Cursor.parse(cursor.encode()) == cursor


@pytest.mark.parametrize(
    "text",
    [
        "", "57", "v1", "v1.", f"v1.{ID}", f"v1.{ID}.", f"v1..{1}", f"v2.{ID}.1", f"v1.{ID}.1-",
        f"v1.{ID}.-1", f"v1.{ID}.1--2", f"v1.{ID}.01", f"v1.{ID}.1.2", f"v1.{ID}.1-2\n",
        f" v1.{ID}.1", f"v1.{ID}.{2**63}", f"v1.{ID}.\u0661", "v1.a b.1", f"v1.{'x' * 65}.1",
    ],
)  # fmt: skip
def test_anything_else_is_a_value_error(text: str) -> None:
    with pytest.raises(ValueError):
        Cursor.parse(text)


def test_at_most_1000_characters() -> None:
    start = f"v1.{ID}."
    longest = start + "-".join(["1"] * ((MAX_LENGTH - len(start)) // 2))
    longest += "0" * (MAX_LENGTH - len(longest))
    assert len(longest) == MAX_LENGTH == 1000 and Cursor.parse(longest).encode() == longest
    with pytest.raises(ValueError):
        Cursor.parse(longest + "0")

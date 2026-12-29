"""How far a webhook was delivered, as the records of the webhooks topic say it."""

from __future__ import annotations

import zlib

import pytest

from patternstudio.api.cursor import Cursor
from patternstudio.api.webhook_progress import Progress, partition_of


def test_a_webhook_has_the_same_partition_on_every_instance() -> None:
    assert partition_of("wh_0123456789ab", 12) == zlib.crc32(b"wh_0123456789ab") % 12
    found = {partition_of(f"wh_{n}", 12) for n in range(300)}
    assert found == set(range(12))


def test_merge_takes_the_highest_offset_of_each_partition() -> None:
    one, other = Progress({0: 7, 1: 9}), Progress({0: 10, 1: 5, 2: 1})
    assert one.merge(other) == other.merge(one) == Progress({0: 10, 1: 9, 2: 1})
    assert one.merge(one) == one


def test_merge_after_the_offsets_went_back_takes_the_newer_count() -> None:
    before = Progress({0: 100}, "a", resets=0)
    after = Progress({0: 3}, "a", resets=1)
    assert before.merge(after) == after.merge(before) == after


def test_a_record_gives_the_same_progress_back() -> None:
    progress = Progress({0: 120, 1: 88, 2: 2**62}, "cQ9H6A9px00", resets=2)
    assert Progress.decode(progress.encode()) == progress
    assert Progress.decode(b'{"topic_id":"a","resets":0,"offsets":{"1":5},"new":1}') == Progress(
        {1: 5}, "a"
    )


@pytest.mark.parametrize(
    "value",
    [
        b"",
        b"\xff",
        b"[]",
        b"{}",
        b'{"topic_id":"a","resets":0,"offsets":[1]}',
        b'{"topic_id":"a","resets":0,"offsets":{"x":1}}',
        b'{"topic_id":"a","resets":0,"offsets":{"0":-1}}',
        b'{"topic_id":"a","resets":0,"offsets":{"0":true}}',
        b'{"topic_id":"a","resets":"0","offsets":{"0":1}}',
        b'{"topic_id":"a","resets":0,"offsets":{"99999999999":1}}',
    ],
)
def test_a_record_that_cannot_be_read(value: bytes) -> None:
    with pytest.raises(ValueError, match="not a progress record"):
        Progress.decode(value)


def test_the_place_in_the_alerts_topic() -> None:
    progress = Progress({0: 4, 2: 6}, "a")
    assert progress.cursor() == Cursor("a", (4, 0, 6))  # a partition nobody has seen: all of it
    assert Progress.at(Cursor("a", (4, 0, 6)), resets=1) == Progress({0: 4, 1: 0, 2: 6}, "a", 1)

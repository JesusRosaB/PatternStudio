"""What the brokers say about a group, for a member that has no partition.

The empty assignment itself (a member that joins before the brokers know the partitions of a new
topic) did not appear with one broker in 30 tries, so it is tested with fakes only
(``tests/unit/runtime/test_empty_assignment.py``). Here the question to the group is tried, and a
member that has nothing because another one has every partition stays healthy. Skipped unless
``PATTERNSTUDIO_KAFKA`` names a bootstrap server.
"""

from __future__ import annotations

import os
import time
import uuid
from collections.abc import Iterator
from typing import Any

import pytest

pytestmark = pytest.mark.integration

if not os.environ.get("PATTERNSTUDIO_KAFKA"):
    pytest.skip("PATTERNSTUDIO_KAFKA is not set", allow_module_level=True)
pytest.importorskip("confluent_kafka")

from cluster import REPLICAS, make_topics

from patternstudio.runtime.assignment import IdleMember, ask_group
from patternstudio.runtime.kafka import KafkaSource

BOOTSTRAP = os.environ.get("PATTERNSTUDIO_KAFKA", "")


@pytest.fixture
def topic() -> Iterator[str]:
    from confluent_kafka.admin import AdminClient, NewTopic

    name = f"ps-ea-{uuid.uuid4().hex[:8]}"
    admin: Any = AdminClient({"bootstrap.servers": BOOTSTRAP})
    make_topics(admin, [NewTopic(name, 2, REPLICAS)])
    yield name
    for future in admin.delete_topics([name]).values():
        future.result(timeout=30)


def test_a_member_that_has_nothing_because_the_others_have_all_stays(topic: str) -> None:
    group = f"ps-ea-group-{uuid.uuid4().hex[:8]}"
    ask = ask_group(BOOTSTRAP, {}, group, [topic], 5.0)
    sources = [KafkaSource(BOOTSTRAP, group, [topic]) for _ in range(3)]
    try:
        deadline = time.monotonic() + 60
        idle: list[KafkaSource] = []
        while len(idle) != 1 or ask() != (2, 2):
            assert time.monotonic() < deadline, f"the group did not settle: {ask()}"
            for source in sources:
                source.poll()
            idle = [s for s in sources if not s.assign()]
        watch = IdleMember("events consumer", [topic], group, ask, empty_s=1.0)
        end = time.monotonic() + 6
        while time.monotonic() < end:
            for source in sources:
                source.poll()
            assert not watch.check(len(idle[0].assign())) and watch.why is None
    finally:
        for source in sources:
            source.close()


def test_the_owners_of_a_group(topic: str) -> None:
    group = f"ps-ea-group-{uuid.uuid4().hex[:8]}"
    source = KafkaSource(BOOTSTRAP, group, [topic])
    try:
        deadline = time.monotonic() + 60
        while not source.assign():
            assert time.monotonic() < deadline, "no partition"
            source.poll()
        ask = ask_group(BOOTSTRAP, {}, group, [topic], 5.0)
        assert ask() == (2, 2)
    finally:
        source.close()
    # nobody in the group: as for a member that waits for the partitions before it joins
    assert ask_group(BOOTSTRAP, {}, group, [topic], 5.0)() == (2, 0)

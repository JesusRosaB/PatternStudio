"""A worker that reads a shared topic: many streams in one log, named by their records."""

from __future__ import annotations

import json
import logging
from collections.abc import Sequence
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from patternstudio.engine.engine import Engine
from patternstudio.engine.match import Match
from patternstudio.ir.models import Rule
from patternstudio.runtime import (
    EventTimeWatermark,
    ManualClock,
    MemoryBroker,
    MemoryDeadLetter,
    MemoryMarkerWriter,
    MemoryRuleFeed,
    MemorySink,
    MemorySnapshotStore,
    RuleUpdate,
    Worker,
    WorkerConfig,
)
from patternstudio.runtime.contracts import Headers, Record
from patternstudio.runtime.metrics import Metrics
from patternstudio.runtime.streams import STREAM_HEADER, SharedTopic

T0 = 1_700_000_000_000
SHARED = {"s": SharedTopic()}


def _on(stream: str, **extra: Any) -> dict[str, Any]:
    return {"event": {"kind": "event", "stream": stream}, **extra}


def _rule(rule_id: str, pattern: dict[str, Any], **extra: Any) -> Rule:
    return Rule.model_validate({"id": rule_id, "name": rule_id, "pattern": pattern, **extra})


def _join(rule_id: str, *steps: dict[str, Any], **extra: Any) -> Rule:
    pattern = {"kind": "sequence", "within_ms": 10_000, "steps": list(steps)}
    return _rule(rule_id, pattern, **{"partition_by": ["o"], **extra})


def _single(rule_id: str, stream: str, **extra: Any) -> Rule:
    return _rule(rule_id, {"kind": "event", "stream": stream}, **extra)


THREE = _join("three", _on("orders"), _on("payments"), _on("shipments"))


def _named(stream: str) -> Headers:
    return ((STREAM_HEADER, stream.encode()),)


class _World:
    """The topics ``s`` (shared, unless ``config`` says otherwise) and ``t``, of one partition."""

    def __init__(self, *rules: Rule, markers: bool = True, **config: Any) -> None:
        self.broker = MemoryBroker({"s": 1, "t": 1, "u": 1})
        self.versions = 0
        for rule in rules:
            self.publish(rule)
        self.sink, self.store = MemorySink(), MemorySnapshotStore()
        self.dead_letters = MemoryDeadLetter()
        self.clock = ManualClock(T0)
        self.config = {"topics": {}, "shared_topics": SHARED, **config}
        self.markers = markers
        self.lives = 0
        self.start()

    def start(self) -> None:
        self.lives += 1
        self.source = self.broker.join("g", f"w{self.lives}")
        self.worker = Worker(
            self.source,
            MemoryRuleFeed(self.broker),
            self.sink,
            self.store,
            self.clock,
            WorkerConfig(**self.config),
            self.dead_letters,
            marker_writer=(
                MemoryMarkerWriter(self.broker, self.clock.now_ms) if self.markers else None
            ),
        )
        self.worker._monotonic = lambda: self.clock.now_ms() / 1000

    def restart(self) -> None:
        self.worker.stop()
        self.source.close()
        self.start()

    def publish(self, rule: Rule) -> None:
        self.versions += 1
        self.broker.publish_rule(RuleUpdate(rule.id, rule, self.versions))

    def send(
        self, headers: Headers | str = (), topic: str = "s", at: int | None = None, **event: Any
    ) -> Record:
        """``at``: appended by the broker that many ms after T0."""
        named = _named(headers) if isinstance(headers, str) else headers
        ts_ms = T0 if at is None else T0 + at
        value = json.dumps(event).encode()
        return self.broker.produce(
            topic, None, value, ts_ms, append_time=at is not None, headers=named
        )

    def run(self) -> None:
        while self.worker.step():
            pass

    @property
    def fired(self) -> list[str]:
        return [m.rule_id for m in self.sink.matches]

    @property
    def reasons(self) -> list[str]:
        return [reason for _, reason in self.dead_letters.records]


# ------------------------------------------------------------ the stream of an event
def test_join_over_three_streams_of_one_topic_alerts_once() -> None:
    w = _World(THREE)
    for stream in ("orders", "payments", "shipments"):
        w.send(stream, o=1)
    w.send("orders", o=2)
    w.send("payments", o=2)  # never shipped
    w.run()
    assert w.fired == ["three"]
    assert w.sink.matches[0].event_ids == ("s:0:0", "s:0:1", "s:0:2")
    assert w.worker.metrics["events"] == 5
    assert w.worker.metrics["unknown_topic"] == 0


def test_a_join_survives_a_restart() -> None:
    w = _World(THREE)
    w.send("orders", o=1)
    w.run()
    w.restart()
    w.send("payments", o=1)
    w.send("shipments", o=1)
    w.run()
    assert w.worker.metrics["snapshots_restored"] == 1
    assert w.fired == ["three"]


def test_a_record_without_a_name_is_of_the_default_stream() -> None:
    shared = {"s": SharedTopic("temps", "kind")}
    w = _World(_single("temp", "temps"), _single("door", "doors"), shared_topics=shared)
    w.send(v=1)
    w.send(kind="doors")
    w.send("temps", kind="doors")  # the header wins
    w.run()
    assert w.fired == ["temp", "door", "temp"]


@pytest.mark.parametrize("append", [None, 0])
def test_an_invalid_name_goes_to_the_dead_letter(
    append: int | None, caplog: pytest.LogCaptureFixture
) -> None:
    w = _World(_single("any", "default"))
    bad = w.send("no spaces", at=append, o=1)
    w.send(at=append, o=1)
    w.run()
    [(record, reason)] = w.dead_letters.records
    assert record == bad
    assert "patternstudio-stream" in reason and "no spaces" in reason
    assert w.worker.metrics["dead_lettered"] == 1
    assert w.worker.metrics["future_timestamps"] == 0
    assert w.worker.metrics["events"] == 1
    assert w.fired == ["any"]
    assert "no spaces" in caplog.text


def test_unreadable_headers_go_to_the_dead_letter() -> None:
    """The record may name any stream: it is not one of the default stream."""
    w = _World(_single("any", "default"))
    log = w.broker._partition_log("s", 0)
    log.append(Record("s", 0, 0, None, b"{}", T0, headers_unreadable=True))
    w.run()
    assert w.fired == []
    assert "unreadable" in w.reasons[0]


def test_an_event_from_the_future_does_not_hide_the_first_bad_name(
    caplog: pytest.LogCaptureFixture,
) -> None:
    w = _World()
    w.send("orders", timestamp=T0 + 10**9)
    w.broker.produce("s", None, b"no json", T0, headers=_named("orders"))
    w.send("no spaces")
    w.run()
    assert w.worker.metrics["future_timestamps"] == 1
    assert w.worker.metrics["dead_lettered"] == 3
    assert "is not a stream name" in caplog.text


# ------------------------------------------------------------ next to --events
def test_an_events_topic_ignores_the_header_but_tells(caplog: pytest.LogCaptureFixture) -> None:
    w = _World(_single("temp", "temps"), topics={"t": "temps"}, shared_topics={})
    w.send("temps", topic="t")
    w.send(topic="t")
    w.send((("trace", b"1"),), topic="t")
    w.run()
    assert w.worker.metrics["foreign_stream_events"] == 0
    assert caplog.text == ""
    for _ in range(3):
        w.send("doors", topic="t")
    w.run()
    assert w.fired == ["temp"] * 6
    assert w.worker.metrics["foreign_stream_events"] == 3
    assert w.worker.stream_events == {"temps": 6}
    warnings = [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING]
    assert len(warnings) == 1
    assert "'t'" in warnings[0] and "doors" in warnings[0] and "--shared-events" in warnings[0]


def test_the_warning_suggests_no_option_that_is_refused(caplog: pytest.LogCaptureFixture) -> None:
    w = _World(topics={"t": "temp room"}, shared_topics={})
    w.send("doors", topic="t")
    w.run()
    assert "doors" in caplog.text and "--shared-events" in caplog.text
    assert "t=temp room" not in caplog.text


def test_both_kinds_of_topics_together() -> None:
    w = _World(THREE, _single("temp", "temps"), topics={"t": "temps"})
    w.send(topic="t")
    for stream in ("orders", "payments", "shipments"):
        w.send(stream, o=1)
    w.send(topic="u")  # neither
    w.run()
    assert sorted(w.fired) == ["temp", "three"]
    assert w.worker.metrics["foreign_stream_events"] == 0


def test_a_stream_of_an_events_topic_is_refused_in_the_shared_topic() -> None:
    """Its rules would be split over two engines, and miss matches without a word."""
    shared = {"s": SharedTopic(field="kind")}
    w = _World(_single("temp", "temps"), topics={"t": "temps"}, shared_topics=shared)
    w.send("temps")
    w.send(kind="temps")
    w.run()
    assert w.fired == []
    assert len(w.reasons) == 2
    assert "'temps'" in w.reasons[0] and "'t'" in w.reasons[0]
    assert w.worker.metrics["future_timestamps"] == 0


def test_a_default_stream_that_an_events_topic_feeds_too() -> None:
    """Accepted with and without the name: rules that keep state on this stream are refused, so
    nothing is split. A stream that only ``--events`` feeds is still refused."""
    w = _World(
        _single("temp", "temps"),
        _single("calm", "temps", cooldown_ms=1000),
        topics={"t": "temps", "u": "doors"},
        shared_topics={"s": SharedTopic("temps", "kind")},
    )
    w.send()
    w.send("temps")  # as the API does
    w.send(kind="temps")
    w.send("doors")
    w.run()
    assert w.fired == ["temp"] * 3
    [reason] = w.reasons
    assert "'doors'" in reason and "'u'" in reason
    assert list(w.worker.rejected_rules()) == ["calm"]


# ------------------------------------------------------------ rules
def test_rules_deployed_while_the_worker_runs() -> None:
    w = _World(topics={"t": "temps"})
    w.run()
    w.publish(THREE)
    w.publish(_join("mixed", _on("orders"), _on("temps")))
    w.run()
    assert list(w.worker.rules) == ["three"]
    assert "'t', 's'" in w.worker.rejected_rules()["mixed"]
    for stream in ("orders", "payments", "shipments"):
        w.send(stream, o=1)
    w.run()
    assert w.fired == ["three"]


def test_an_absence_of_a_stream_that_no_record_can_name_is_rejected() -> None:
    w = _World(_join("typo", _on("orders"), _on("pay ments", mode="not")))
    w.run()
    assert "'pay ments'" in w.worker.rejected_rules()["typo"]


# ------------------------------------------------------------ time
def test_an_absence_over_two_streams_fires_through_a_marker() -> None:
    """The marker names no stream: it is no event of the default one."""
    unpaid = _join("unpaid", _on("orders"), _on("payments", mode="not"))
    w = _World(unpaid, _single("any", "default"))
    w.send("orders", at=0, o=1)
    w.send("orders", at=0, o=2)
    w.send("payments", at=100, o=2)
    w.run()
    w.clock.set(T0 + 10_000)
    for _ in range(20):
        w.clock.advance(500)
        w.worker.step()
    assert w.worker.metrics["time_markers_written"] > 0
    assert w.fired == ["unpaid"]
    assert w.worker.metrics["dead_lettered"] == 0
    assert w.worker.stream_events == {"orders": 2, "payments": 1}
    assert w.worker.partition_runtimes[("s", 0)].clock is not None


def test_a_shared_topic_is_saved_and_committed() -> None:
    w = _World(THREE)
    w.send("orders", o=1)
    w.run()
    w.worker.stop()
    assert w.store.load("s", 0) is not None
    assert w.broker.committed("g", "s", 0) == 1


def test_event_time_watermark_moves_with_a_shared_topic() -> None:
    unpaid = _join("unpaid", _on("orders"), _on("payments", mode="not"), time_semantics="event")
    w = _World(unpaid, watermark=EventTimeWatermark(max_out_of_orderness_ms=0))
    w.send("orders", o=1, timestamp=T0)
    w.send("shipments", o=9, timestamp=T0 + 20_000)
    w.run()
    assert w.fired == ["unpaid"]


# ------------------------------------------------------------ metrics
def test_events_are_counted_for_each_stream_up_to_a_limit() -> None:
    w = _World()
    for i in range(101):
        w.send(f"n{i}")
    w.send("n0")
    w.send("n100")
    w.send("other")  # shares the series of the rest
    w.run()
    counts = w.worker.stream_events
    assert len(counts) == 101
    assert (counts["n0"], counts["n99"], counts["other"]) == (2, 1, 3)
    assert sum(counts.values()) == w.worker.metrics["events"]
    text = Metrics.from_worker(w.worker).render_prometheus()
    assert text.count("\npatternstudio_stream_events_total{") == 101
    assert text.count("# TYPE patternstudio_stream_events_total counter") == 1
    assert 'patternstudio_stream_events_total{stream="other"} 3\n' in text


def test_a_stream_named_other_takes_no_place() -> None:
    w = _World()
    w.send("other")
    for i in range(100):
        w.send(f"n{i}")
    w.run()
    assert len(w.worker.stream_events) == 101
    assert w.worker.stream_events["other"] == 1


def test_events_that_no_active_rule_reads_are_counted() -> None:
    w = _World(THREE, _single("off", "doors", enabled=False))
    w.send("orders")
    w.send("ordres")
    w.send("doors")
    w.run()
    assert w.worker.metrics["events_without_rule"] == 2
    w.publish(_single("on", "doors"))
    w.send("doors")
    w.run()
    assert w.worker.metrics["events_without_rule"] == 2
    w.broker.publish_rule(RuleUpdate("on", None, 99))
    w.send("doors")
    w.run()
    assert w.worker.metrics["events_without_rule"] == 3


def test_the_new_counters_are_exported() -> None:
    text = Metrics.from_worker(_World().worker).render_prometheus()
    assert "\npatternstudio_events_without_rule_total 0\n" in text
    assert "\npatternstudio_foreign_stream_events_total 0\n" in text


# ------------------------------------------------------------ config
def test_config_refuses_what_makes_no_sense() -> None:
    with pytest.raises(ValueError, match="'s'"):
        WorkerConfig(topics={"s": "a"}, shared_topics=SHARED)
    with pytest.raises(ValueError, match="non-empty"):
        WorkerConfig(topics={}, shared_topics={"": SharedTopic()})
    with pytest.raises(TypeError, match="SharedTopic"):
        WorkerConfig(topics={}, shared_topics={"s": "default"})  # type: ignore[dict-item]
    with pytest.raises(TypeError, match="mapping"):
        WorkerConfig(topics={}, shared_topics=["s"])  # type: ignore[arg-type]
    given_ = dict(SHARED)
    config = WorkerConfig(topics={"t": "a"}, shared_topics=given_)
    given_["x"] = SharedTopic()
    assert dict(config.shared_topics) == SHARED
    assert config.events_topics == ("t", "s")
    assert WorkerConfig(topics={"t": "a"}).shared_topics == {}


# ------------------------------------------------------------ the same as without Kafka
STREAMS = ("orders", "payments", "shipments")
RULES = (
    THREE,
    _join("unpaid", _on("orders"), _on("payments", mode="not")),
    _rule(
        "all",
        {
            "kind": "all_of",
            "within_ms": 5000,
            "items": [{"kind": "event", "stream": s} for s in STREAMS],
        },
        partition_by=["o"],
        cooldown_ms=3000,
    ),
    _single("each", "payments"),
)
Event = tuple[int, str, int]  # ms since the one before, stream, order
EVENTS = st.lists(
    st.tuples(st.integers(0, 6000), st.sampled_from(STREAMS), st.integers(0, 1)), max_size=30
)


def _embedded(events: Sequence[Event]) -> list[Match]:
    engine = Engine()
    for rule in RULES:
        engine.add_rule(rule)
    out: list[Match] = []
    now = T0
    for i, (wait, stream, order) in enumerate(events):
        now += wait
        out += engine.on_watermark(now - 1)
        out += engine.on_event({"o": order}, now, stream, event_id=f"s:0:{i}", now_ms=now)
    return out


@settings(max_examples=150, deadline=None)
@given(events=EVENTS, cut=st.integers(0, 30), poll_max=st.integers(1, 7))
def test_same_matches_as_the_embedded_engine(events: list[Event], cut: int, poll_max: int) -> None:
    """Also with a restart in between, and however the log is cut into polls."""
    w = _World(*RULES, markers=False, poll_max=poll_max)  # a marker would take an offset
    at = 0
    for i, (wait, stream, order) in enumerate(events):
        if i == cut:
            w.run()
            w.restart()
        at += wait
        w.send(stream, at=at, o=order)
    w.run()
    expected = _embedded(events)
    assert [(m.rule_id, m.match_id, m.ts_ms) for m in w.sink.matches] == [
        (m.rule_id, m.match_id, m.ts_ms) for m in expected
    ]

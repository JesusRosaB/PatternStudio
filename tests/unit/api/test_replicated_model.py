"""A model of three instances of the replicated API over one fake log (design 6.3).

Hypothesis makes changes of rules on any instance, stops one instance at the start of any step 1 to
6 of a change (``config_writer``) while the others go on, lets it go on later, and loses the answer
to a commit. After each step the instances agree with a model of what was answered:

- every change that was answered with 2xx is in the history, once;
- the versions of a rule have no holes;
- no 409 without a real conflict, against the state when the change was decided;
- the rules topic, compacted, holds the enabled rules of the config topic, and nothing else.

A stopped instance only stops its writer: its reader goes on. The writer gets enough time that the
calls of its client are not taken for hung ones while it waits. Step 1 stops at ``init_transactions``
when the change needs a new producer (after a fence), else at ``begin_transaction``. Another rule
holds back the reader of one instance while another instance commits, and then makes a change on the
one that is behind: it must wait for its reader (step 3), or it decides on an old state.

By default every run tries the same examples (profile ``fixed``). For a lab run that finds new ones::

    HYPOTHESIS_PROFILE=random PATTERNSTUDIO_TEST_MODEL_EXAMPLES=500 python -m pytest \
        tests/unit/api/test_replicated_model.py -k model
"""

from __future__ import annotations

import itertools
import json
import os
import threading
import time
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient
from hypothesis import HealthCheck, event, settings
from hypothesis import strategies as st
from hypothesis.control import currently_in_test_context
from hypothesis.stateful import (
    RuleBasedStateMachine,
    initialize,
    invariant,
    precondition,
    rule,
)

from patternstudio.api.app import create_app
from patternstudio.api.config_reader import ConfigFollower
from patternstudio.api.config_records import ConfigState
from patternstudio.api.config_writer import ConfigWriter
from patternstudio.api.replica import Replica
from patternstudio.api.settings import Settings
from patternstudio.runtime.kafka import KAFKA_ERROR_CODES

from .conftest import TOKEN
from .fake_log import BOOTSTRAP, FakeLog, Stop, kafka_error
from .kafka_changes import BOX, CONFIG, META, RULES, follower_options, rules_follower
from .live_rules import threshold

POSITION = "PatternStudio-Config-Position"
IDS = ("a", "b")
CHANGE_S = 30.0  # the time of a change: longer than a stop, so no call is taken for a hung one
STOPPED_S = 20.0  # the longest wait for a stopped instance
HELD_S = 0.3  # how long a reader stays behind while a change waits for it


class Pausing:
    """Stops the writer of one instance at the start of a step of its next change: 1 begin (with a
    new producer if needed), 2 the barrier, 3 wait for the reader, 4 ``work``, 5 the records of the
    change, 6 the commit. While ``held`` is set, the reader of the instance reads nothing."""

    def __init__(self, log: FakeLog) -> None:
        self.log = log
        self.phase = 0  # the step that the writer is in
        self.held = threading.Event()
        self._armed: tuple[int, Stop] | None = None

    def consumer(self, conf: dict[str, Any]) -> Any:
        return _HeldConsumer(self.log.consumer(conf), self.held)

    def arm(self, step: int) -> Stop:
        stop = Stop()
        self._armed = step, stop
        return stop

    def disarm(self) -> None:
        if self._armed is not None:
            self._armed[1].release()
        self._armed = None

    def at(self, step: int) -> None:
        self.phase = step
        if self._armed is not None and self._armed[0] == step:
            _, stop = self._armed
            self._armed = None
            stop.wait_here()

    def producer(self, conf: dict[str, Any]) -> Any:
        return _Producer(self.log.producer(conf), self)

    def reader(self, reader: ConfigFollower) -> Any:
        return _Reader(reader, self)


class _HeldConsumer:
    def __init__(self, inner: Any, held: threading.Event) -> None:
        self._inner = inner
        self._held = held

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    def poll(self, timeout: float = -1) -> Any:
        if self._held.is_set():
            time.sleep(0.01)
            return None
        return self._inner.poll(timeout)


class _Producer:
    def __init__(self, inner: Any, pausing: Pausing) -> None:
        self._inner = inner
        self._pausing = pausing

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    def init_transactions(self, timeout: float = -1) -> None:
        self._pausing.at(1)
        self._inner.init_transactions(timeout)

    def begin_transaction(self) -> None:
        self._pausing.at(1)
        self._inner.begin_transaction()

    def produce(self, *args: Any, **kw: Any) -> None:
        if self._pausing.phase == 1:
            self._pausing.at(2)
        elif self._pausing.phase == 4:
            self._pausing.at(5)
        self._inner.produce(*args, **kw)

    def flush(self, timeout: float = -1) -> int:
        left = int(self._inner.flush(timeout))
        if self._pausing.phase == 2:
            self._pausing.at(3)
        return left

    def commit_transaction(self, timeout: float = -1) -> None:
        self._pausing.at(6)
        self._pausing.phase = 0
        self._inner.commit_transaction(timeout)

    def abort_transaction(self, timeout: float = -1) -> None:
        self._pausing.phase = 0
        self._inner.abort_transaction(timeout)


class _Reader:
    def __init__(self, inner: ConfigFollower, pausing: Pausing) -> None:
        self._inner = inner
        self._pausing = pausing

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    def wait_for(self, position: int, timeout: float) -> bool:
        done = self._inner.wait_for(position, timeout)
        if self._pausing.phase == 3:
            self._pausing.at(4)
        return done


def _client(log: FakeLog, pausing: Pausing) -> TestClient:
    options = follower_options(log) | {"consumer_factory": pausing.consumer}
    reader = ConfigFollower(BOOTSTRAP, CONFIG, ConfigState(BOX), **options)
    writer = ConfigWriter(
        BOOTSTRAP, CONFIG, RULES, pausing.reader(reader), producer_factory=pausing.producer
    )
    made = Replica(
        *(reader, rules_follower(log), writer, META),
        max_versions=100,
        timeout_s=CHANGE_S,
        load_timeout_s=3.0,
        tend_every_s=0.01,
    )
    app = create_app(Settings(tokens=(TOKEN,)), replica=made)
    client = TestClient(
        app, raise_server_exceptions=False, headers={"Authorization": f"Bearer {TOKEN}"}
    )
    client.__enter__()
    return client


# -- what is expected ---------------------------------------------------------------------------


@dataclass
class Stored:
    """A rule as the model knows it: the description of each version, and whether it is on."""

    versions: dict[int, str]
    enabled: bool = True

    @property
    def version(self) -> int:
        return max(self.versions)


@dataclass
class Op:
    """A change. ``expected``: ``None``, ``"current"`` or ``"stale"``, made a number when sent."""

    kind: str  # create, replace, enable, disable, delete, restore
    rule_id: str
    expected: str | None = None
    version: int = 1  # of restore
    text: str = ""
    expected_version: int | None = None


Model = dict[str, Stored]


def _copy(model: Model) -> Model:
    return {k: Stored(dict(v.versions), v.enabled) for k, v in model.items()}


def expect(model: Model, op: Op) -> tuple[int, Model]:
    """The answer and the model after it, if the change is decided against ``model``."""
    after = _copy(model)
    found = after.get(op.rule_id)
    if op.kind == "create":
        if found is not None:
            return 409, model
        after[op.rule_id] = Stored({1: op.text})
        return 201, after
    if found is None:
        return 404, model
    if op.kind == "replace":
        if op.expected_version is not None and op.expected_version != found.version:
            return 409, model
        found.versions[found.version + 1] = op.text
        found.enabled = True  # the body says nothing else
        return 200, after
    if op.kind in ("enable", "disable"):
        found.enabled = op.kind == "enable"
        return 200, after
    if op.kind == "delete":
        del after[op.rule_id]
        return 204, after
    assert op.kind == "restore"
    if op.version not in found.versions:
        return 404, model
    text = found.versions[op.version]
    if text != found.versions[found.version]:  # else it is the rule as it is: no new version
        found.versions[found.version + 1] = text
    return 200, after


ops = st.builds(
    Op,
    kind=st.sampled_from(["create", "replace", "enable", "disable", "delete", "restore"]),
    rule_id=st.sampled_from(IDS),
    expected=st.sampled_from([None, "current", "stale"]),
    version=st.integers(1, 4),
)
UNSURE = {"outcome_unknown"}


def _note(text: str) -> None:
    if currently_in_test_context():
        event(text)


NOTHING_DONE = {"rules_busy", "backend_unavailable"}


@dataclass
class Stopped:
    index: int
    op: Op
    stop: Stop
    thread: threading.Thread
    answers: list[httpx.Response]


class ReplicatedModel(RuleBasedStateMachine):
    def __init__(self) -> None:
        super().__init__()
        self.log = FakeLog()
        self.log.create(CONFIG)
        self.log.create(RULES)
        self.pausing = [Pausing(self.log) for _ in range(3)]
        self.clients: list[TestClient] = []
        for pausing in self.pausing:
            self.clients.append(_client(self.log, pausing))
        self.model: Model = {}
        self.texts = itertools.count()
        self.position = 0
        self.stopped: Stopped | None = None

    # -- sending ----------------------------------------------------------------------------

    def _prepare(self, op: Op) -> Op:
        op.text = f"text {next(self.texts)}"
        found = self.model.get(op.rule_id)
        if op.kind == "replace" and op.expected is not None:
            now = found.version if found is not None else 1
            op.expected_version = now if op.expected == "current" else (2 if now == 1 else now - 1)
        return op

    def _send(self, index: int, op: Op, *, position: bool = True) -> httpx.Response:
        client = self.clients[index]
        path = f"/v2/rules/{op.rule_id}"
        body = threshold(op.rule_id, description=op.text)
        headers = {POSITION: str(self.position)} if position else {}
        if op.kind == "create":
            return client.post("/v2/rules", json=body, headers=headers)
        if op.kind == "replace":
            params = (
                {} if op.expected_version is None else {"expected_version": op.expected_version}
            )
            return client.put(path, json=body, params=params, headers=headers)
        if op.kind in ("enable", "disable"):
            return client.post(f"{path}/{op.kind}", headers=headers)
        if op.kind == "delete":
            return client.delete(path, headers=headers)
        return client.post(f"{path}/versions/{op.version}/restore", headers=headers)

    def _answered(self, op: Op, answer: httpx.Response, *, stopped: bool = False) -> None:
        """Check the answer against the model now, and take its change into the model."""
        if POSITION in answer.headers:
            self.position = max(self.position, int(answer.headers[POSITION]))
        code, after = expect(self.model, op)
        error = answer.json().get("error", {}).get("code") if answer.status_code >= 400 else None
        if stopped:
            _note(f"a stopped {op.kind} answered {answer.status_code} {error or ''}")
        if stopped and answer.status_code == 503 and error in UNSURE | NOTHING_DONE:
            # either is right for an unknown outcome; the state tells which one it was
            if error in UNSURE and self._agrees(after):
                self.model = after
            else:
                self._check(self.model)
            return
        assert answer.status_code == code, (op, answer.status_code, answer.text, self.model)
        self.model = after

    # -- rules ------------------------------------------------------------------------------

    @initialize()
    def a_rule(self) -> None:
        self.change(0, Op("create", "a"))

    def _free(self, index: int) -> int:
        """Another instance than the stopped one."""
        if self.stopped is not None and self.stopped.index == index:
            return (index + 1) % 3
        return index

    @rule(index=st.integers(0, 2), op=ops)
    def change(self, index: int, op: Op) -> None:
        index = self._free(index)
        op = self._prepare(op)
        self._answered(op, self._send(index, op))

    @rule(index=st.integers(0, 2), op=ops)
    def lose_the_answer_to_a_commit(self, index: int, op: Op) -> None:
        index = self._free(index)
        op = self._prepare(op)
        lost = kafka_error(KAFKA_ERROR_CODES["_TIMED_OUT"], "_TIMED_OUT", retriable=True)
        self.log.fail_at("commit", lost, done=True)
        try:
            self._answered(op, self._send(index, op))
        finally:
            self.log._failures.pop("commit", None)

    @precondition(lambda self: self.stopped is None)
    @rule(index=st.integers(0, 2), op=ops, step=st.integers(1, 6))
    def stop_an_instance(self, index: int, op: Op, step: int) -> None:
        op = self._prepare(op)
        stop = self.pausing[index].arm(step)
        answers: list[httpx.Response] = []
        thread = threading.Thread(target=lambda: answers.append(self._send(index, op)))
        thread.start()
        while not stop.reached.wait(0.01):
            if not thread.is_alive():  # the change never got to the step: refused before
                self.pausing[index].disarm()
                thread.join()
                self._answered(op, answers[0])
                return
        _note(f"stopped at step {step}")
        self.stopped = Stopped(index, op, stop, thread, answers)

    @precondition(lambda self: self.stopped is not None)
    @rule()
    def let_it_go_on(self) -> None:
        stopped = self.stopped
        assert stopped is not None
        self.stopped = None
        stopped.stop.release()
        stopped.thread.join(STOPPED_S + CHANGE_S)
        assert not stopped.thread.is_alive(), "the stopped instance never answered"
        self._answered(stopped.op, stopped.answers[0], stopped=True)

    @precondition(lambda self: self.stopped is None)
    @rule(behind=st.integers(0, 2), other=st.integers(1, 2), first=ops, then=ops)
    def change_on_an_instance_whose_reader_is_behind(
        self, behind: int, other: int, first: Op, then: Op
    ) -> None:
        """Its reader has not read the change of ``other`` when ``then`` comes. No position header:
        the request itself does not wait for the reader, only the writer does (step 3)."""
        pausing = self.pausing[behind]
        pausing.held.set()
        answers: list[httpx.Response] = []
        thread = threading.Thread(
            target=lambda: answers.append(self._send(behind, then, position=False))
        )
        try:
            self.change((behind + other) % 3, first)
            then = self._prepare(then)
            thread.start()
            thread.join(HELD_S)  # it waits for its reader, or decides on what it has
        finally:
            pausing.held.clear()
        thread.join(CHANGE_S)
        assert not thread.is_alive(), "the change never answered"
        self._answered(then, answers[0])

    # -- invariants -------------------------------------------------------------------------

    @invariant()
    def instances_agree_with_the_model(self) -> None:
        if self.stopped is None:
            self._check(self.model)

    def _state(self, client: TestClient) -> Model:
        headers = {POSITION: str(self.position)}
        found: Model = {}
        for rule_id in IDS:
            got = client.get(f"/v2/rules/{rule_id}", headers=headers)
            if got.status_code == 404:
                continue
            assert got.status_code == 200, got.text
            head = got.json()
            listed = client.get(f"/v2/rules/{rule_id}/versions?limit=100", headers=headers)
            assert listed.status_code == 200, listed.text
            versions = {v["version"]: v["rule"]["description"] for v in listed.json()["versions"]}
            assert head["version"] == max(versions)
            assert head["rule"]["description"] == versions[head["version"]]
            found[rule_id] = Stored(versions, head["rule"]["enabled"])
        return found

    def _agrees(self, model: Model) -> bool:
        return self._state(self.clients[0]) == model

    def _check(self, model: Model) -> None:
        for client in self.clients:
            state = self._state(client)
            assert state == model, (state, model)
            for stored in state.values():  # no holes
                assert sorted(stored.versions) == list(range(1, stored.version + 1))
        published: dict[str, Any] = {}
        for key, value in self.log.committed(RULES):  # compacted: the newest of each key
            assert key is not None
            published[key.decode()] = None if value is None else json.loads(value)
        live = {k: v for k, v in published.items() if v is not None}
        enabled = {k: s for k, s in model.items() if s.enabled}
        assert set(live) == set(enabled), (published, model)
        for rule_id, document in live.items():
            assert document["description"] == enabled[rule_id].versions[enabled[rule_id].version]

    def teardown(self) -> None:
        for pausing in self.pausing:
            pausing.disarm()
        if self.stopped is not None:
            self.stopped.stop.release()
            self.stopped.thread.join(STOPPED_S + CHANGE_S)
        self.log.release_all()
        for client in self.clients:
            client.__exit__(None, None, None)


ReplicatedModel.TestCase.settings = settings(
    max_examples=int(os.environ.get("PATTERNSTUDIO_TEST_MODEL_EXAMPLES", "20")),
    stateful_step_count=12,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large],
)
test_replicated_api_model = ReplicatedModel.TestCase


# -- each step for sure; Hypothesis may not stop at every one of them ----------------------------


@pytest.fixture
def machine() -> Iterator[ReplicatedModel]:
    made = ReplicatedModel()
    try:
        made.a_rule()
        yield made
    finally:
        made.teardown()


@pytest.mark.parametrize("expected", [None, "current"])
@pytest.mark.parametrize("step", range(1, 7))
def test_an_instance_stopped_at_a_step_is_fenced_and_answers_the_truth(
    machine: ReplicatedModel, step: int, expected: str | None
) -> None:
    """With ``expected_version`` its replace is a conflict, without it a version of its own: the
    true answers. A 503 would say nothing was changed, which is true, but not what was asked."""
    machine.stop_an_instance(1, Op("replace", "a", expected=expected), step)
    stopped = machine.stopped
    assert stopped is not None, "the step was not reached"
    machine.change(2, Op("replace", "a"))
    machine.instances_agree_with_the_model()
    machine.let_it_go_on()  # checks the answer against the model
    machine.instances_agree_with_the_model()
    [answer] = stopped.answers
    if expected:
        assert answer.status_code == 409, answer.text
        assert answer.json()["error"]["code"] == "version_conflict"
    else:
        assert answer.status_code == 200, answer.text
    assert machine.model["a"].version == (2 if expected else 3)


@pytest.mark.parametrize("then", ["current", "stale"])
def test_a_change_on_an_instance_whose_reader_is_behind_waits_for_it(
    machine: ReplicatedModel, then: str
) -> None:
    """Instance 1 has not read version 2 when its replace comes: it must decide against version 2."""
    machine.change_on_an_instance_whose_reader_is_behind(
        1, 1, Op("replace", "a"), Op("replace", "a", expected=then)
    )
    machine.instances_agree_with_the_model()
    assert machine.model["a"].version == (3 if then == "current" else 2)


@pytest.mark.parametrize(
    "op",
    [
        Op("create", "b"),
        Op("replace", "a", expected="current"),
        Op("disable", "a"),
        Op("delete", "a"),
    ],
    ids=lambda op: op.kind,
)
def test_a_lost_answer_to_a_commit_is_settled_as_a_success(
    machine: ReplicatedModel, op: Op
) -> None:
    before = len(machine.log.calls)
    machine.lose_the_answer_to_a_commit(1, op)  # checks the answer
    assert machine.log.calls[before:].count("commit") == 1  # it was not made again
    machine.instances_agree_with_the_model()

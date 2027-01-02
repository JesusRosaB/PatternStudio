"""Routes (R28, P15): the API accepts rules over several topics and any key, and records in the
config topic, in the transaction of the rules, which topics the routers copy for them."""

from __future__ import annotations

import dataclasses
import hashlib
import json
import sys
import types
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from fastapi.testclient import TestClient

from patternstudio.api.app import create_app
from patternstudio.api.backend import RouteTopicCollides, RouteTopicLimit, RouteTopicMissing
from patternstudio.api.changes import Change
from patternstudio.api.config_records import (
    ConfigState,
    Route,
    decode,
    encode_key,
    encode_value,
    routed_topic,
)
from patternstudio.api.config_repair import _nothing_signed, settle_meta
from patternstudio.api.config_transfer import import_db
from patternstudio.api.config_writer import Draft, WriterUnavailable
from patternstudio.api.errors import ApiError
from patternstudio.api.kafka_backend import KafkaBackend
from patternstudio.api.replica import Replica
from patternstudio.api.settings import Settings
from patternstudio.api.store import SqliteRuleStore
from patternstudio.runtime.rule_signing import (
    HEADER,
    RuleSigner,
    SignatureInvalid,
    public_key_id,
    verify_record,
)

from .conftest import TOKEN
from .kafka_changes import CONFIG, META, Cluster, Instance, replica
from .live_rules import rule, threshold
from .test_config_store import Overtaken
from .test_startup import Instances, eventually

H = {"Authorization": f"Bearer {TOKEN}"}
HASH12 = "114fc99fb73e"  # of the JSON list ["usuario ñ"]: see test_the_hash_is_of_the_json_list
FIXTURES = Path(__file__).parent.parent.parent / "fixtures" / "v2_1"


def join(rid: str = "j", *streams: str, partition_by: tuple[str, ...] = ("k",)) -> dict[str, Any]:
    """A sequence over ``streams`` (default: orders, then payments)."""
    steps = [{"event": {"kind": "event", "stream": s}} for s in streams or ("orders", "payments")]
    return {
        "ir_version": 3,
        "id": rid,
        "name": f"name-{rid}",
        "partition_by": list(partition_by),
        "pattern": {"kind": "sequence", "within_ms": 60_000, "steps": steps},
    }


def keyed(rid: str, *fields: str) -> dict[str, Any]:
    """A rule of the default stream, the events topic ``ev``, with this ``partition_by``."""
    return threshold(rid, partition_by=list(fields))


# ------------------------------------------------------------------------------------ names
@pytest.mark.parametrize(
    ("fields", "name"),
    [
        (["user_id"], "patternstudio.routed.user_id"),
        (["a", "b"], "patternstudio.routed.a.b"),
        (["usuario ñ"], "patternstudio.routed.h" + HASH12),
        (["plant-1", "line_2"], "patternstudio.routed.plant-1.line_2"),
    ],
)
def test_routed_topic_name(fields: list[str], name: str) -> None:
    assert routed_topic(fields) == name


def test_the_hash_is_of_the_json_list() -> None:
    def hashed(fields: list[str]) -> str:
        text = json.dumps(fields, ensure_ascii=False, separators=(",", ":"))
        return "patternstudio.routed.h" + hashlib.sha256(text.encode()).hexdigest()[:12]

    assert hashed(["usuario ñ"]).endswith(HASH12)
    long = ["f" * 30, "g" * 30]  # 21 + 61 characters: more than 80
    for fields in (["a.b"], [], long, ["h0123456789ab"], ["a", "b c"]):
        assert routed_topic(fields) == hashed(fields), fields
    assert routed_topic(["a.b"]) != routed_topic(["a", "b"])
    assert len(routed_topic(["x" * 59])) == 80  # still readable


# ---------------------------------------------------------------------------------- records
ROUTE = Route(("orders", "payments"), ("k",), "patternstudio.routed.k", ("a", "b"))


def test_a_route_record_round_trips() -> None:
    raw = encode_value(ROUTE)
    assert json.loads(raw or b"") == {
        "sources": ["orders", "payments"],
        "key_fields": ["k"],
        "rules": ["a", "b"],
    }
    assert decode(encode_key(("route", ROUTE.topic)), raw) == (("route", ROUTE.topic), ROUTE)
    state = ConfigState()
    state.apply(0, encode_key(("route", ROUTE.topic)), raw)
    assert state.routes == {ROUTE.topic: ROUTE} and not state.empty
    state.apply(1, encode_key(("route", ROUTE.topic)), None)
    assert state.routes == {} and state.empty


@pytest.mark.parametrize(
    "value",
    [
        {"sources": ["orders"], "key_fields": ["j"], "rules": ["a"]},  # another topic
        {"sources": [], "key_fields": ["k"], "rules": ["a"]},
        {"sources": ["orders"], "key_fields": ["k"], "rules": []},
        {"sources": ["orders"], "key_fields": "k", "rules": ["a"]},
    ],
)
def test_a_route_record_that_does_not_fit_its_topic_is_broken(value: dict[str, Any]) -> None:
    state = ConfigState()
    state.apply(0, encode_key(("route", ROUTE.topic)), json.dumps(value).encode())
    assert state.routes == {} and state.broken == {("route", ROUTE.topic)}


def test_a_route_record_is_skipped_by_the_reader_of_2_1() -> None:
    """2.1 skips the kind, and refuses the topic at ``["meta"]`` of format 2 before: it never
    writes a topic that holds routes."""
    source = (FIXTURES / "config_records_2_1_0.py.txt").read_text(encoding="utf-8")
    module = types.ModuleType("config_records_2_1_0")
    sys.modules[module.__name__] = module
    try:
        exec(compile(source, "config_records_2_1_0.py", "exec"), module.__dict__)  # noqa: S102
        state = module.ConfigState()
        state.apply(0, encode_key(("route", ROUTE.topic)), encode_value(ROUTE))
        assert state.unknown_records == 1 and state.bad_records == 0
        with pytest.raises(module.NewerFormatError):
            state.apply(1, encode_key(("meta",)), encode_value(META))
    finally:
        del sys.modules[module.__name__]


# ------------------------------------------------------------------------- in the config topic
@pytest.fixture
def cluster() -> Iterator[Cluster]:
    made = Cluster()
    yield made
    made.close()


def _with_meta(instance: Instance) -> Instance:
    instance.writer.run(lambda state, _: (None, Draft([], lambda _: [(("meta",), META)])), 10)
    return instance


@pytest.fixture
def one(cluster: Cluster) -> Instance:
    return _with_meta(cluster.instance())


def create(doc: dict[str, Any]) -> Callable[[Change], bool]:
    def work(change: Change) -> bool:
        change.publish(change.rules.create(rule(doc)))
        return change.routed(str(doc["id"]))

    return work


def committed_state(cluster: Cluster) -> ConfigState:
    """What a new reader of the config topic finds."""
    state = ConfigState()
    for offset, (key, value) in enumerate(cluster.log.committed(CONFIG)):
        if key is not None:
            state.apply(offset, key, value)
    return state


def consistent(state: ConfigState) -> None:
    """Every enabled rule that needs a route is one of its rules, and every rule of a route is
    there."""
    routes, shared = state.routes, state.meta is not None and state.meta.shared
    for head in state.rules():
        steps = head.document["pattern"].get("steps", [])
        streams = {s["event"].get("stream", "default") for s in steps}
        split = len(streams) > 1 and not shared
        needs = head.enabled and (split or "k" not in head.document["partition_by"])
        found = [t for t, r in routes.items() if head.rule_id in r.rules]
        assert found == ([routed_topic(head.document["partition_by"])] if needs else []), head
    for route in routes.values():
        assert all(state.rule(r) is not None for r in route.rules), route


def test_two_rules_share_a_route_and_its_sources(cluster: Cluster, one: Instance) -> None:
    assert one.do(create(join("a"))) is True
    assert one.do(create(join("b", "default", "refunds"))) is True
    route = one.state.routes["patternstudio.routed.k"]
    assert route == Route(
        ("ev", "orders", "payments", "refunds"), ("k",), "patternstudio.routed.k", ("a", "b")
    )
    one.do(lambda change: change.rules.delete("a"))
    route = one.state.routes["patternstudio.routed.k"]
    assert (route.sources, route.rules) == (("ev", "refunds"), ("b",))
    consistent(committed_state(cluster))


def test_the_route_is_written_in_the_transaction_of_the_rule(
    cluster: Cluster, one: Instance
) -> None:
    """The records of one change stand between its barrier and its commit, nothing else."""
    one.do(create(join("a")))
    keys = [json.loads(k) for k, _ in cluster.log.committed(CONFIG) if k is not None]
    start = max(i for i, k in enumerate(keys) if k == ["barrier"])
    assert sorted(map(tuple, keys[start + 1 :])) == [
        ("route", "patternstudio.routed.k"),
        ("rule", "a"),
        ("version", "a", 1),
    ]


def test_a_crash_between_two_writes_leaves_no_rule_without_its_route(
    cluster: Cluster, one: Instance
) -> None:
    """A change is one transaction: a second one, which a crash would never write, is refused."""
    real, runs = one.writer.run, []

    def crash_after_the_first(work: Any, timeout_s: float, **kw: Any) -> Any:
        runs.append(1)
        if len(runs) > 1:
            raise WriterUnavailable("the process stopped")
        return real(work, timeout_s, **kw)

    one.writer.run = crash_after_the_first  # type: ignore[method-assign]
    for doc in (join("a"), keyed("b", "user_id")):
        runs.clear()
        try:
            one.do(create(doc))
        except ApiError:
            pass
        consistent(committed_state(cluster))
    assert set(committed_state(cluster).routes) == {
        "patternstudio.routed.k",
        "patternstudio.routed.user_id",
    }


def test_a_replaced_rule_moves_to_its_new_route(one: Instance) -> None:
    one.do(create(keyed("a", "user_id")))
    one.do(create(keyed("b", "user_id")))
    one.do(lambda change: change.publish(change.rules.replace(rule(keyed("a", "account")))))
    assert {t: r.rules for t, r in one.state.routes.items()} == {
        "patternstudio.routed.account": ("a",),
        "patternstudio.routed.user_id": ("b",),
    }
    one.do(lambda change: change.publish(change.rules.replace(rule(keyed("b", "k")))))
    assert list(one.state.routes) == ["patternstudio.routed.account"]


def test_a_disabled_rule_leaves_its_route(one: Instance) -> None:
    one.do(create(keyed("a", "user_id")))
    assert one.do(lambda change: (change.rules.set_enabled("a", False), change.routed("a"))[1]) is (
        False
    )
    assert one.state.routes == {}
    assert one.do(lambda change: (change.rules.set_enabled("a", True), change.routed("a"))[1])
    assert one.state.routes["patternstudio.routed.user_id"].rules == ("a",)


def test_writers_of_one_route_at_once(cluster: Cluster, one: Instance) -> None:
    """Another instance adds a rule to the route while this one's change runs: this one's change
    runs again on the newer state, and the route keeps both rules."""
    other = cluster.instance()
    changes = Overtaken(one.changes, lambda: other.do(create(join("b", "default", "refunds"))))
    assert changes.run(create(join("a"))).value is True
    assert changes.runs == 2
    route = committed_state(cluster).routes["patternstudio.routed.k"]
    assert route.rules == ("a", "b")
    assert route.sources == ("ev", "orders", "payments", "refunds")


def test_a_rule_that_needs_no_route_writes_none(cluster: Cluster, one: Instance) -> None:
    assert one.do(create(keyed("a", "k", "user_id"))) is False
    assert one.do(create(join("b", "default", "default"))) is False
    assert one.state.routes == {}
    assert not any(json.loads(k)[0] == "route" for k, _ in cluster.log.committed(CONFIG) if k)


def test_without_meta_nothing_is_routed(cluster: Cluster) -> None:
    bare = cluster.instance()  # a topic that no instance has settled: not a real start
    assert bare.do(create(join("a"))) is False and bare.state.routes == {}


def test_route_records_are_signed(cluster: Cluster) -> None:
    key = Ed25519PrivateKey.generate()
    signed = _with_meta(cluster.instance(signer=RuleSigner(key)))
    signed.do(create(join("a")))
    signed.do(lambda change: change.rules.delete("a"))
    public = {public_key_id(key.public_key()): key.public_key()}
    routes = 0
    for _, entry in cluster.log.committed_entries(cluster.log.topics[CONFIG].logs[0]):
        if entry.key is None or entry.marker is not None:
            continue
        headers = dict(entry.headers or ())
        if json.loads(entry.key)[0] == "route":
            routes += 1
            verify_record(public, CONFIG, entry.key, entry.value, headers.get(HEADER))
        else:
            assert HEADER not in headers
            with pytest.raises(SignatureInvalid):
                verify_record(public, CONFIG, entry.key, entry.value, None)
    assert routes == 2  # the route and its tombstone


def _newest_route(cluster: Cluster, topic: str) -> tuple[bytes, bytes | None, bytes | None]:
    found = None
    for _, entry in cluster.log.committed_entries(cluster.log.topics[CONFIG].logs[0]):
        if (
            entry.key is not None
            and entry.marker is None
            and json.loads(entry.key)
            == [
                "route",
                topic,
            ]
        ):
            found = (entry.key, entry.value, dict(entry.headers or ()).get(HEADER))
    assert found is not None
    return found


def test_a_new_key_signs_the_routes_again(cluster: Cluster) -> None:
    """A new pair of keys (docs/high-availability.md, "A new key pair"): the start of an API with
    the new key and the public key before signs the routes again too, so a router or a worker that
    has only the new public key still finds the route (review of 3.0, I1)."""
    old, new = Ed25519PrivateKey.generate(), Ed25519PrivateKey.generate()
    _with_meta(cluster.instance(signer=RuleSigner(old))).do(create(join("a")))
    made = replica(cluster.log, signer=RuleSigner(new, trusted=[old.public_key()]))
    made.start()
    made.stop()
    only_new = {public_key_id(new.public_key()): new.public_key()}
    key, value, header = _newest_route(cluster, "patternstudio.routed.k")
    verify_record(only_new, CONFIG, key, value, header)
    assert json.loads(value or b"null")["rules"] == ["a"]


def test_a_route_written_without_the_key_is_not_signed_later(cluster: Cluster) -> None:
    key = Ed25519PrivateKey.generate()
    _with_meta(cluster.instance(signer=RuleSigner(key))).do(create(join("a")))
    cluster.instance().do(create(keyed("b", "user_id")))  # the password, not the key
    made = replica(cluster.log, signer=RuleSigner(key))
    made.start()
    made.stop()
    public = {public_key_id(key.public_key()): key.public_key()}
    verify_record(public, CONFIG, *_newest_route(cluster, "patternstudio.routed.k"))
    with pytest.raises(SignatureInvalid):
        verify_record(public, CONFIG, *_newest_route(cluster, "patternstudio.routed.user_id"))


def test_a_route_signed_once_counts_as_signed(cluster: Cluster) -> None:
    """As for the rules, the whole history of a route counts, not only its newest record: an
    unsigned copy written after a signed one does not make the config topic look as 2.1 left it
    for PATTERNSTUDIO_API_RULES_SIGN_UNSIGNED=once (review of 3.0)."""
    _with_meta(cluster.instance(signer=RuleSigner(Ed25519PrivateKey.generate()))).do(
        create(join("a"))
    )
    key, value, _ = _newest_route(cluster, "patternstudio.routed.k")
    cluster.log.append(CONFIG, key, value)  # no signature
    made = replica(cluster.log)
    made.start()
    made.stop()
    assert made.state.route_records()["patternstudio.routed.k"][2] is None
    assert not _nothing_signed(made.state, {}, any_signed=False)


# ------------------------------------------------------------------------------------ the API
class Topics:
    """The routed topics that the API makes, or refuses to."""

    def __init__(self) -> None:
        self.made: list[tuple[str, str]] = []
        self.refused = False
        self.limit: int | None = None

    def ensure(self, topic: str, like: str) -> None:
        if self.refused:
            raise RouteTopicMissing(topic)
        known = {t for t, _ in self.made}
        if self.limit is not None and topic not in known and len(known) >= self.limit:
            raise RouteTopicLimit(topic, self.limit)
        self.made.append((topic, like))


class Api(Instances):
    def __init__(self) -> None:
        super().__init__()
        self.topics = Topics()
        self.max_rules = Settings().max_rules

    def app(self, made: Replica) -> TestClient:
        backend = KafkaBackend(
            "broker-7:9092",
            events_topic="ev",
            rules_topic=made.expected.rules_topic,
            alerts_topic="al",
            event_key_fields=("k",),
            start_timeout_s=2.0,
            producer_factory=self.events.producer,
            consumer_factory=self.alerts.consumer,
            look=self.alerts.look,
            rules_from=made.state,
            route_topics=self.topics,
        )
        settings = Settings(tokens=(TOKEN,), event_key_fields=("k",), max_rules=self.max_rules)
        app = create_app(settings, backend=backend, replica=made)
        return TestClient(app, raise_server_exceptions=False, headers=H)

    def state(self, instance: int = 0) -> ConfigState:
        made: Replica = self.running[instance].app.state.replica  # type: ignore[attr-defined]
        return made.state


@pytest.fixture
def api() -> Iterator[Api]:
    made = Api()
    yield made
    made.log.release_all()
    made.stop()


def test_two_topic_rule_is_routed(api: Api) -> None:
    c = api.start()
    r = c.post("/v2/rules", json=join("j"))
    body = r.json()
    assert r.status_code == 201, r.text
    topic = "patternstudio.routed.k"
    state = api.state()
    assert body["routed"] is True and state.routes[topic].sources == ("orders", "payments")
    assert state.routes[topic] == Route(("orders", "payments"), ("k",), topic, ("j",))
    assert api.topics.made == [(topic, "ev")]  # before the change
    warnings = c.post("/v2/rules/validate", json=join("j")).json()["warnings"]
    assert any(w.startswith("routed rule") for w in warnings)


def test_partition_by_without_key_fields_is_routed(api: Api) -> None:
    c = api.start()
    body = c.post("/v2/rules", json=keyed("u", "user_id")).json()
    topic = "patternstudio.routed.user_id"
    assert body["routed"] is True
    assert api.state().routes[topic] == Route(("ev",), ("user_id",), topic, ("u",))


def test_rule_that_needs_no_route(api: Api) -> None:
    c = api.start()
    body = c.post("/v2/rules", json=keyed("a", "k")).json()
    assert body["routed"] is False
    assert api.state().routes == {} and api.topics.made == []
    disabled = c.post("/v2/rules", json={**join("j"), "enabled": False}).json()
    assert disabled["routed"] is False and api.topics.made == []


def test_last_rule_removed_removes_the_route(api: Api) -> None:
    c = api.start()
    topic = "patternstudio.routed.user_id"
    for rid in ("a", "b"):
        assert c.post("/v2/rules", json=keyed(rid, "user_id")).json()["routed"] is True
    assert c.delete("/v2/rules/a").status_code == 204
    assert api.state().routes[topic].rules == ("b",)
    assert c.delete("/v2/rules/b").status_code == 204
    assert topic not in api.state().routes
    assert api.values(CONFIG)[json.dumps(["route", topic], separators=(",", ":"))] is None


def test_enable_replace_and_restore_answer_routed(api: Api) -> None:
    c = api.start()
    assert c.post("/v2/rules", json={**keyed("a", "user_id"), "enabled": False}).status_code == 201
    assert api.topics.made == []
    assert c.post("/v2/rules/a/enable").json()["routed"] is True
    assert api.topics.made == [("patternstudio.routed.user_id", "ev")]
    assert c.put("/v2/rules/a", json=keyed("a", "k")).json()["routed"] is False
    assert api.state().routes == {}
    r = c.post("/v2/rules/a/versions/1/restore")
    assert (r.status_code, r.json()["routed"]) == (200, True)
    assert list(api.state().routes) == ["patternstudio.routed.user_id"]
    assert c.post("/v2/rules/a/disable").json()["routed"] is False


def test_no_routed_topic_for_a_change_that_is_refused(api: Api) -> None:
    """The checks of a change come before its routed topic is made (security review of 3.0,
    I2): a refused change leaves no topic behind."""
    api.max_rules = 1
    c = api.start()
    assert c.post("/v2/rules", json=keyed("a", "k")).status_code == 201
    r = c.post("/v2/rules", json=keyed("b", "user_id"))
    assert (r.status_code, r.json()["error"]["code"]) == (409, "rule_limit")
    r = c.post("/v2/rules", json=keyed("a", "user_id"))
    assert r.status_code == 409, r.text
    r = c.put("/v2/rules/a", params={"expected_version": 7}, json=keyed("a", "user_id"))
    assert (r.status_code, r.json()["error"]["code"]) == (409, "version_conflict")
    r = c.put("/v2/rules/nobody", json=keyed("nobody", "user_id"))  # no such rule
    assert r.status_code == 404, r.text
    assert api.topics.made == []


def test_routed_topics_stop_at_their_limit(api: Api) -> None:
    """A ``write`` token that changes ``partition_by`` again and again makes at most the limit of
    routed topics; then 409 ``route_limit``, and nothing is changed."""
    api.topics.limit = 2
    c = api.start()
    assert c.post("/v2/rules", json=keyed("a", "f0")).status_code == 201
    assert c.put("/v2/rules/a", json=keyed("a", "f1")).status_code == 200
    r = c.put("/v2/rules/a", json=keyed("a", "f2"))
    error = r.json()["error"]
    assert (r.status_code, error["code"]) == (409, "route_limit"), r.text
    assert error["details"] == {"topic": "patternstudio.routed.f2", "limit": 2}
    assert list(api.state().routes) == ["patternstudio.routed.f1"]
    assert c.put("/v2/rules/a", json=keyed("a", "f0")).status_code == 200  # exists: no new one
    assert len(api.topics.made) == 3


def test_missing_topic_without_permission(api: Api) -> None:
    c = api.start()
    api.topics.refused = True
    topic = "patternstudio.routed.k"
    r = c.post("/v2/rules", json=join("j"))
    error = r.json()["error"]
    status, code, message = r.status_code, error["code"], error["message"]
    assert (status, code) == (503, "route_topic_missing") and topic in message
    assert len(message) <= 160 and error["details"] == {"topic": topic}
    assert c.get("/v2/rules/j").status_code == 404 and api.state().routes == {}
    spanish = c.post("/v2/rules", json=join("j"), headers={"Accept-Language": "es"})
    assert (
        spanish.json()["error"]["message"]
        == f"Falta el topic {topic} de esta ruta, y esta API no puede crearlo."
    )


def test_a_stream_that_no_copy_can_name_is_refused(api: Api) -> None:
    c = api.start()
    r = c.post("/v2/rules", json=join("j", "orders", "pay ments"))
    assert (r.status_code, r.json()["error"]["code"]) == (409, "stream_name_invalid")
    assert r.json()["error"]["details"] == {"streams": ["pay ments"]}


def test_one_server_answers_not_routed() -> None:
    with TestClient(create_app(Settings(tokens=(TOKEN,))), headers=H) as c:
        assert c.post("/v2/rules", json=threshold("a")).json()["routed"] is False


def test_the_instances_agree_on_the_routes(api: Api) -> None:
    first, second = api.start(), api.start()
    assert first.post("/v2/rules", json=join("j")).json()["routed"] is True
    assert second.post("/v2/rules", json=keyed("u", "user_id")).json()["routed"] is True
    both = {"patternstudio.routed.k", "patternstudio.routed.user_id"}
    eventually(lambda: set(api.state(0).routes) == set(api.state(1).routes) == both)


# ------------------------------------------------------------------ changes of every rule at once
def test_a_topic_made_shared_rebuilds_the_routes(cluster: Cluster, one: Instance) -> None:
    """A join of two topics needs no route once they are one shared topic; the route goes in the
    transaction of ``["meta"]``, not with the next change of that rule."""
    one.do(create(join("a", "default", "orders")))
    one.do(create(keyed("u", "user_id")))
    assert set(one.state.routes) == {"patternstudio.routed.k", "patternstudio.routed.user_id"}
    settle_meta(one.writer, dataclasses.replace(META, shared=True), {}, timeout_s=10)
    state = committed_state(cluster)
    assert state.meta is not None and state.meta.shared
    consistent(state)
    assert list(state.routes) == ["patternstudio.routed.user_id"]
    assert state.routes["patternstudio.routed.user_id"].sources == ("ev",)
    one.do(create(keyed("b", "k")))  # an unrelated change
    consistent(committed_state(cluster))


def test_imported_rules_get_their_routes(cluster: Cluster, tmp_path: Path) -> None:
    """A database of 2.0 with one server could hold rules that 2.1 refused in Kafka."""
    path = tmp_path / "rules.db"
    store = SqliteRuleStore(str(path))
    for doc in (join("a"), keyed("u", "user_id"), keyed("fits", "k")):
        store.create(rule(doc))
    store.create(rule({**join("off"), "enabled": False}))
    store.close()
    fresh = cluster.instance()
    import_db(path, fresh.changes, expected=META)
    state = committed_state(cluster)
    consistent(state)
    assert {t: r.rules for t, r in state.routes.items()} == {
        "patternstudio.routed.k": ("a",),
        "patternstudio.routed.user_id": ("u",),
    }
    assert state.routes["patternstudio.routed.k"].sources == ("orders", "payments")


def test_a_route_topic_that_kafka_takes_for_another(api: Api) -> None:
    c = api.start()
    other = "patternstudio.routed.user.id"

    def collides(topic: str, like: str) -> None:
        raise RouteTopicCollides(topic, other)

    api.topics.ensure = collides  # type: ignore[method-assign]
    r = c.post("/v2/rules", json=keyed("u", "user_id"))
    error = r.json()["error"]
    assert (r.status_code, error["code"]) == (503, "route_topic_missing")
    assert error["details"] == {"topic": ROUTED_USER, "collides_with": other}
    assert ROUTED_USER in error["message"] and len(error["message"]) <= 160
    assert "Retry-After" not in r.headers
    es = c.post("/v2/rules", json=keyed("u", "user_id"), headers={"Accept-Language": "es"})
    assert es.json()["error"]["message"].startswith("No se puede crear el topic")


ROUTED_USER = "patternstudio.routed.user_id"

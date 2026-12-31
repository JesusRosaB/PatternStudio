"""The web console with example rules and a stand-in for the AI provider, to look at and to test.

    python scripts/console_demo.py            # then open http://127.0.0.1:8010/ui/
    python scripts/console_demo.py --replicated

Everything is in memory, no model is called and nothing leaves this computer: the "assistant" knows
one rule (three failed logins) and a few changes to it (a time limit, a severity, a cooldown).
It listens on 127.0.0.1 only, and the token is public: this is not for real use.

``--replicated`` runs two instances that keep their state in one config topic, over the fake Kafka
of the unit tests (so it needs this source tree, not only the package). One address is in front of
both and changes sides every 3 s (``--switch-s``), and then ends the alert streams of the side that
it leaves, as a load balancer does when an instance goes away. Each answer names its instance in
the header ``PatternStudio-Demo-Instance`` (``a`` or ``b``). No worker runs: each event that is
sent becomes one alert of "Three failed logins", for the user of the event. The example rules have
no ``partition_by`` there, as the fake events topic has no key fields.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import re
import threading
import time
from collections.abc import Awaitable, Callable, MutableMapping
from typing import Any

import uvicorn

from patternstudio.api.app import create_app
from patternstudio.api.server import ApiServer
from patternstudio.api.settings import Settings
from patternstudio.api.store import MemoryRuleStore
from patternstudio.api.streams import MemoryStreamRegistry, StreamSchema
from patternstudio.ir.models import Rule

HOST = "127.0.0.1"
TOKEN = "demo-token"
MINUTE = 60_000

LOGINS: dict[str, Any] = {
    "ir_version": 3,
    "id": "failed-logins",
    "name": "Three failed logins",
    "description": "Someone may be guessing the password of a user.",
    "severity": "warning",
    "tags": ["security"],
    "partition_by": ["user"],
    "pattern": {
        "kind": "sequence",
        "within_ms": MINUTE,
        "steps": [
            {
                "event": {
                    "kind": "event",
                    "stream": "logins",
                    "alias": "failed",
                    "where": {"kind": "cmp", "field": "status", "op": "==", "value": "failure"},
                },
                "quantifier": {"min": 3, "max": 3},
            }
        ],
    },
}

EXAMPLES: list[dict[str, Any]] = [
    {
        "ir_version": 3,
        "id": "oven-too-hot",
        "name": "Oven too hot",
        "description": "The average temperature of an oven stays high.",
        "severity": "critical",
        "tags": ["plant"],
        "partition_by": ["oven_id"],
        "cooldown_ms": 10 * MINUTE,
        "pattern": {
            "kind": "window",
            "stream": "ovens",
            "window": {"type": "sliding", "size_ms": 5 * MINUTE},
            "field": "temperature",
            "agg": "avg",
            "op": ">",
            "value": 240,
        },
    },
    {
        "ir_version": 3,
        "id": "order-without-payment",
        "name": "Order without payment",
        "description": "Nobody paid the order in half an hour.",
        "severity": "info",
        "tags": ["shop"],
        "partition_by": ["order_id"],
        "pattern": {
            "kind": "sequence",
            "within_ms": 30 * MINUTE,
            "steps": [
                {"event": {"kind": "event", "stream": "orders", "alias": "order"}},
                {"event": {"kind": "event", "stream": "payments"}, "mode": "not"},
            ],
        },
    },
]

STREAMS = {
    "logins": StreamSchema({"user": "string", "status": "string", "ip": "string"}, "Logins"),
    "ovens": StreamSchema({"oven_id": "string", "temperature": "number"}, "Sensors of the ovens"),
}


class DemoProvider:
    """Answers by a few fixed rules, always the same for the same request."""

    def complete(self, system: str, user: str, *, timeout_s: float) -> str:
        del system, timeout_s
        current = re.search(r"<current_rule>\n(.*?)\n</current_rule>", user, re.DOTALL)
        request = re.search(r"<request>\n(.*?)\n</request>", user, re.DOTALL)
        text = request[1].lower() if request else ""
        if "nonsense" in text:
            return "I cannot make a rule of that."
        rule = json.loads(current[1]) if current else json.loads(json.dumps(LOGINS))
        if current:
            self._change(rule, text)
        return json.dumps(rule)

    @staticmethod
    def _change(rule: dict[str, Any], text: str) -> None:
        minutes = re.search(r"(\d+) minut", text)
        if minutes:
            ms = int(minutes[1]) * MINUTE
            pattern = rule["pattern"]
            if re.search(r"alert", text):
                rule["cooldown_ms"] = ms
            elif pattern["kind"] == "window":
                pattern["window"]["size_ms"] = ms
            else:
                pattern["within_ms"] = ms
        if re.search(r"cr[ií]tic", text):
            rule["severity"] = "critical"


Scope = MutableMapping[str, Any]
Message = MutableMapping[str, Any]
Receive = Callable[[], Awaitable[Message]]
Send = Callable[[Message], Awaitable[None]]
App = Callable[[Scope, Receive, Send], Awaitable[None]]

INSTANCE_HEADER = b"patternstudio-demo-instance"
FRAMES_PATH = "/demo/alert-frames"  # what the alert streams sent, for the browser tests
NAMES = ("a", "b")


class Sides:
    """One address in front of several apps. Each request goes to the side of the moment; an alert
    stream ends when the address changes sides, so that the console must go on elsewhere."""

    def __init__(
        self, apps: list[Any], every_s: float, start: Callable[[], Awaitable[None]]
    ) -> None:
        self._apps = apps
        self._every_s = every_s
        self._start = start
        self.alerts_sent: list[str] = []
        """The ``match_id`` of each alert frame that reached a client, repeats included."""

    def _side(self) -> int:
        return int(time.monotonic() / self._every_s) % len(self._apps)

    def _next_change_s(self) -> float:
        now = time.monotonic()
        return (int(now / self._every_s) + 1) * self._every_s - now

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "lifespan":
            await self._lifespan(receive, send)
            return
        if scope["type"] == "http" and scope["path"] == FRAMES_PATH:
            await self._frames(send)
            return
        side = self._side()
        app = self._apps[side]

        async def named(message: Message) -> None:
            if message["type"] == "http.response.start":
                headers = [*message.get("headers", []), (INSTANCE_HEADER, NAMES[side].encode())]
                message = {**message, "headers": headers}
            await send(message)

        if scope["type"] == "http" and scope["path"] == "/v2/alerts/stream":
            await self._stream(app, scope, receive, named)
        else:
            await app(scope, receive, named)

    async def _frames(self, send: Send) -> None:
        body = json.dumps({"alerts": self.alerts_sent}).encode()
        headers = [(b"content-type", b"application/json"), (b"cache-control", b"no-store")]
        await send({"type": "http.response.start", "status": 200, "headers": headers})
        await send({"type": "http.response.body", "body": body})

    def _count(self, body: bytes) -> None:
        # the frames of the server are whole in each piece, and their data is one line of JSON
        for data in re.findall(rb"^event: alert\ndata: (.*)$", body, re.MULTILINE):
            self.alerts_sent.append(json.loads(data)["match_id"])

    async def _stream(self, app: App, scope: Scope, receive: Receive, send: Send) -> None:
        lock = asyncio.Lock()
        left = asyncio.Event()
        state = {"started": False, "ended": False}
        waiting: asyncio.Future[Message] | None = None

        async def to_client(message: Message) -> None:
            async with lock:
                if state["ended"]:
                    return
                state["started"] = True
                if message["type"] == "http.response.body":
                    self._count(message.get("body", b""))
                    state["ended"] = not message.get("more_body")
                await send(message)

        async def from_client() -> Message:
            nonlocal waiting
            if waiting is None:
                waiting = asyncio.ensure_future(receive())
            gone = asyncio.ensure_future(left.wait())
            done, _ = await asyncio.wait({waiting, gone}, return_when=asyncio.FIRST_COMPLETED)
            gone.cancel()
            if waiting in done:
                message, waiting = waiting.result(), None
                return message
            return {"type": "http.disconnect"}

        async def change_sides() -> None:
            while True:
                await asyncio.sleep(self._next_change_s() + 0.001)
                async with lock:
                    if not state["started"]:
                        continue  # no answer to end yet
                    if not state["ended"]:
                        state["ended"] = True
                        await send({"type": "http.response.body", "body": b"", "more_body": False})
                left.set()
                return

        changer = asyncio.ensure_future(change_sides())
        try:
            await app(scope, from_client, to_client)
        finally:
            changer.cancel()
            if waiting is not None:
                waiting.cancel()

    async def _lifespan(self, receive: Receive, send: Send) -> None:
        await receive()  # startup
        async with contextlib.AsyncExitStack() as running:
            try:
                for app in self._apps:
                    await running.enter_async_context(app.router.lifespan_context(app))
                await self._start()
            except Exception as exc:  # noqa: BLE001 - uvicorn must hear of any failure of the start
                await send({"type": "lifespan.startup.failed", "message": repr(exc)})
                return
            await send({"type": "lifespan.startup.complete"})
            await receive()  # shutdown
        await send({"type": "lifespan.shutdown.complete"})


async def call(app: App, method: str, path: str, body: object) -> None:
    """One request to the app itself, without a client library (the ``api`` extra has none)."""
    data = json.dumps(body).encode()
    headers = [
        (b"authorization", f"Bearer {TOKEN}".encode()),
        (b"content-type", b"application/json"),
    ]
    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode(),
        "query_string": b"",
        "root_path": "",
        "headers": headers,
        "client": (HOST, 0),
        "server": (HOST, 0),
    }
    status: list[int] = []

    async def receive() -> Message:
        return {"type": "http.request", "body": data, "more_body": False}

    async def send(message: Message) -> None:
        if message["type"] == "http.response.start":
            status.append(message["status"])

    await app(scope, receive, send)
    if not status or status[0] >= 300:
        raise RuntimeError(f"{method} {path} answered {status}")


def replicated_app(switch_s: float, nl: DemoProvider | None) -> Sides:
    """The two instances behind one address. Their lifespan (which the server runs) starts them,
    adds the example rules and streams, and starts the stand-in worker."""
    from patternstudio.api.config_records import FORMAT, Meta
    from patternstudio.api.kafka_backend import KafkaBackend
    from tests.unit.api import fake_kafka
    from tests.unit.api.fake_alerts import AlertTopic
    from tests.unit.api.fake_log import FakeLog
    from tests.unit.api.kafka_changes import CONFIG, META, RULES, replica

    log = FakeLog()
    log.create(CONFIG)
    log.create(RULES)
    events = fake_kafka.Cluster()
    alerts = AlertTopic(partitions=3)
    count, count_lock = [0], threading.Lock()
    meta = Meta(FORMAT, (), "ev", RULES, "default", True, None, secret_key_id=META.secret_key_id)
    settings = Settings(tokens=(TOKEN,), ai_rate_per_min=600, ai_burst=100)
    apps = []
    for _ in NAMES:
        made = replica(log, meta)
        backend = KafkaBackend(
            "broker-7:9092",
            events_topic="ev",
            rules_topic=RULES,
            alerts_topic="al",
            start_timeout_s=10.0,
            producer_factory=events.producer,
            consumer_factory=alerts.consumer,
            look=alerts.look,
            rules_from=made.state,
            shared=True,
        )
        apps.append(create_app(settings, backend=backend, replica=made, nl=nl))

    def worker() -> None:
        """Each event that was sent becomes an alert, on the partitions in turn."""
        done = 0
        while True:
            batch = events.sent_after(done)
            done += len(batch)
            for value in (value for topic, _, value in batch if topic == "ev"):
                event = json.loads(value or b"{}")
                now = int(time.time() * 1000)
                ts = event.get("timestamp", now)
                with count_lock:
                    count[0] += 1
                    match_id = f"demo-{count[0]}"
                alerts.write(
                    {
                        "match_id": match_id,
                        "rule_id": LOGINS["id"],
                        "rule_name": LOGINS["name"],
                        "severity": LOGINS["severity"],
                        "ts_ms": ts,
                        "emitted_at_ms": now,
                        "partition_key": [event.get("user")],
                        "events": {"failed": [event]},
                        "event_ts": {"failed": [ts]},
                        "details": {},
                    }
                )
            time.sleep(0.02)

    async def seed() -> None:
        for rule in EXAMPLES:
            await call(apps[0], "POST", "/v2/rules", {**rule, "partition_by": []})
        for name, schema in STREAMS.items():
            body = {"fields": schema.fields, "description": schema.description}
            await call(apps[0], "PUT", f"/v2/streams/{name}", body)
        threading.Thread(target=worker, name="demo-worker", daemon=True).start()

    return Sides(apps, switch_s, seed)


def replicated(args: argparse.Namespace, nl: DemoProvider | None) -> None:
    app = replicated_app(args.switch_s, nl)
    config = uvicorn.Config(app, host=HOST, port=args.port, http="h11", log_level="warning")
    address = f"http://{HOST}:{args.port}/ui/"
    print(f"PatternStudio console, two instances: {address}  token: {TOKEN}", flush=True)
    uvicorn.Server(config).run()


def main() -> None:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    parser.add_argument("--port", type=int, default=8010)
    parser.add_argument("--no-ai", action="store_true", help="as a server without an AI provider")
    parser.add_argument(
        "--replicated", action="store_true", help="two instances behind one address"
    )
    parser.add_argument(
        "--switch-s", type=float, default=3.0, help="with --replicated: seconds on one side"
    )
    args = parser.parse_args()
    nl = None if args.no_ai else DemoProvider()
    if args.replicated:
        replicated(args, nl)
        return

    store = MemoryRuleStore()
    for rule in EXAMPLES:
        store.create(Rule.model_validate(rule))
    streams = MemoryStreamRegistry()
    for name, schema in STREAMS.items():
        streams.put(name, schema)
    settings = Settings(tokens=(TOKEN,), ai_rate_per_min=600, ai_burst=100)
    app = create_app(settings, store=store, streams=streams, nl=nl)
    config = uvicorn.Config(app, host=HOST, port=args.port, http="h11", log_level="warning")
    print(f"PatternStudio console: http://{HOST}:{args.port}/ui/  token: {TOKEN}", flush=True)
    ApiServer(config).run()


if __name__ == "__main__":  # each dry-run starts a child process that imports this module
    main()

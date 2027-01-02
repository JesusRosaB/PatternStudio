# PatternStudio

[Español](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/README.es.md) | English

PatternStudio watches streams of events and raises an alert when a pattern appears: a value that is too
high, an average over five minutes, "three failed logins and then a successful one", "an order that
nobody paid". You write the pattern as a rule, in a web console or as JSON, and change it while events
flow. It is written in Python and needs no Java or Spark: one process on your computer, or workers
over Kafka on three machines, of which any one can fail.

![From a sentence to a rule, its diagram and a test with example events, in the web console](docs/images/first-rule.gif)

> **Status: 3.0.0b1, Beta.** One server, the Kafka workers, the three machines and the upgrade from 2.1 are covered by
> unit, integration and fault tests. What is verified and what is still to do:
> [docs/runtime.md](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/docs/runtime.md#what-is-not-verified).

**Contents:** [Quick start](#quick-start-in-60-seconds) · [The web console](#the-web-console) ·
[What a rule can say](#what-a-rule-can-say) · [Modes of use](#modes-of-use) ·
[Rules from natural language](#rules-from-natural-language) · [Configuration](#configuration) ·
[Guarantees](#guarantees) · [Documentation](#documentation)

## Quick start in 60 seconds

You need Python 3.12 or later and Git. The package is not on PyPI yet, so install it from a clone.

**1. Install.** On Linux or macOS:

```bash
git clone --branch v3.0.0b1 https://github.com/JesusRosaB/PatternStudio.git
cd PatternStudio
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[api,sdk]"
```

On Windows, with PowerShell. With Python 3.12, `pip install -e` does not work in a folder whose path has letters such as
`ú`; use Python 3.13 or later there, or another folder:

```powershell
git clone --branch v3.0.0b1 https://github.com/JesusRosaB/PatternStudio.git
cd PatternStudio
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -e ".[api,sdk]"
```

**2. Start the server.** The token is a password that you choose. The file `rules.db` keeps the rules, the webhooks, the
recent alerts and the open windows and sequences.

```bash
export PATTERNSTUDIO_API_TOKENS=dev-token
python -m patternstudio.api serve --embedded --db rules.db
```

```powershell
$env:PATTERNSTUDIO_API_TOKENS = "dev-token"
python -m patternstudio.api serve --embedded --db rules.db
```

**3. Make a rule and see an alert.** Open <http://127.0.0.1:8000/ui/> and enter the token, `dev-token`. Then:

1. Choose **Create the first rule** (later it is **New rule**) and the template **High temperature**: the
   average of the last minute is above 75.
2. Choose **Save and activate**.
3. Choose **Test**, then **Load an example** and **Run the test**. The console writes events that fit
   the rule, and shows the alerts that they would raise. Nothing changes on the server.
4. Choose **Send live…** to send those events to the server, confirm, and open **See the alerts**.

`Ctrl+C` stops the server.

**Only want to look around?** This starts a demo with example rules, in memory, at
<http://127.0.0.1:8010/ui/>. The token is `demo-token`. Its assistant is a stand-in that knows one rule, the one
in the animation above; no AI model is called.

```
python scripts/console_demo.py
```

## The web console

The server has it at `/ui/`, in English and Spanish, light and dark. It needs no Node.js and loads nothing
from other sites. The browser keeps the token until you close the tab.

**Rules.** Search them, switch them on and off, delete them, or go back to an earlier version.

![The list of rules, each with its severity, tags and a switch](docs/images/rules.png)

**Editor.** Start from a sentence, a template or an empty rule. Edit it with blocks or as JSON; the diagram
and the explanation in words follow each change. The sentence box needs an
[AI service](#rules-from-natural-language); everything else works without one.

![The rule made from a sentence: its diagram and what it does in words](docs/images/editor.png)

![The same rule as blocks: its name, severity and conditions](docs/images/editor-blocks.png)

**Test.** Try a rule on events that you paste, or on an example that the console writes. Nothing changes on the
server.

![The test page: three events on the left, the alert they raise on the right](docs/images/test.png)

**Alerts.** They appear as they happen, with the events that caused them. Filter them by rule or severity.

![The alerts page, connected live, with one alert open](docs/images/alerts.png)

With [several instances](#4-three-machines) the page follows the alerts by a cursor that every instance knows, so
it goes on where it was when a load balancer sends it to another instance. Below, the address changes from one
instance to the other every 3 seconds (`python scripts/console_demo.py --replicated`); no alert is missing or shown
twice:

![Ten alerts arrive one by one on the alerts page while two instances take turns behind one address](docs/images/alerts-live.gif)

**Settings** has the limits of the server, the descriptions of your streams, and webhooks that send each alert
to another program.

## What a rule can say

| To detect | Use |
|---|---|
| a reading above 80 | one event with a condition |
| an average above 240 in the last 5 minutes | a window with an aggregate |
| three failed logins, then a successful one | a sequence with a repeated step |
| an order without a payment in 10 minutes | a sequence with a step that must **not** happen |
| a card used in two countries | a sequence that compares an event with an earlier one |
| a leak and a pressure drop, in any order | `all_of` |
| an order in one stream and its payment in another | a sequence over two streams |

This is the order without a payment, as JSON:

```json
{
  "ir_version": 3,
  "id": "unpaid-order",
  "name": "Order without payment",
  "severity": "warning",
  "partition_by": ["order_id"],
  "pattern": {
    "kind": "sequence",
    "within_ms": 600000,
    "steps": [
      {"event": {"kind": "event", "where": {"kind": "cmp", "field": "type", "op": "==", "value": "order"}}},
      {"event": {"kind": "event", "where": {"kind": "cmp", "field": "type", "op": "==", "value": "payment"}}, "mode": "not"}
    ]
  }
}
```

`partition_by` keeps each order apart. For sensors or users, name the field that identifies them.

| | |
|---|---|
| Conditions | `>`, `<`, `>=`, `<=`, `==`, `!=`, `between`, `in`, `contains`, `starts_with`, `ends_with`, `regex`, `exists`, joined with `and`, `or`, `not` |
| Windows | `tumbling` (fixed blocks of time), `sliding` (the last stretch of time), `session` (until events stop for a while) |
| Aggregates | `avg`, `sum`, `min`, `max`, `count`, `stddev`, `variance`, `p50`, `p90`, `p95`, `p99`, `rate`, `delta`, `first`, `last`, `distinct_count` |
| Combinations | `sequence`, `all_of`, `any_of` |
| Alerts | a severity (`info`, `warning`, `critical`), the events that matched, and `cooldown_ms`, a silence after each alert |

## Modes of use

There are four ways to use it, with the same rules and the same engine:

| | What runs | Good for |
|---|---|---|
| [**Library**](#1-library-inside-your-program) | the engine, inside your program | adding rules to a Python application |
| [**One server**](#2-one-server) | the web console, the HTTP API and the engine in one process | trying it out, one machine |
| [**Kafka**](#3-kafka) | the console and the API in front of Kafka, and several workers, on one or more machines | more load, events that are already in Kafka |
| [**Three machines**](#4-three-machines) | three Kafka brokers, workers and API instances that share their rules through Kafka | production: any one machine can fail |

One server keeps everything in one process. With Kafka, workers share the partitions of the events and save their
state in Kafka, so a partition moves to another worker when one stops:

```mermaid
flowchart LR
    subgraph one["One server"]
        C1["console, Python client,<br>any HTTP client"] --> A1["API + engine<br>(rules in SQLite)"]
    end
    subgraph kafka["Kafka"]
        C2["console, clients"] --> A2["API"]
        P["your producers"] --> K[("Kafka: events, rules,<br>alerts, state")]
        A2 --> K
        K <--> W["workers, one engine<br>per partition"]
    end
```

On three machines every machine runs a broker, workers and an API. The APIs keep rules, versions, streams and
webhooks in a topic of their own, so any of them takes changes and serves alerts:

```mermaid
flowchart LR
    C["console, Python client,<br>any HTTP client"] --> LB["load balancer<br>(or the client tries each address)"]
    subgraph m1["machine 1"]
        A1["API"] ~~~ W1["workers"] ~~~ K1[("broker")]
    end
    subgraph m2["machine 2"]
        A2["API"] ~~~ W2["workers"] ~~~ K2[("broker")]
    end
    subgraph m3["machine 3"]
        A3["API"] ~~~ W3["workers"] ~~~ K3[("broker")]
    end
    LB --> A1 & A2 & A3
    K1 -.-|"replicas, TLS"| K2 -.- K3
```

Install what your mode needs. Keep the quotes: some shells give brackets a meaning of their own.

| Mode | Command, in the clone |
|---|---|
| Library | `pip install -e .` |
| One server and the Python client | `pip install -e ".[api,sdk]"` |
| Kafka, three machines | `pip install -e ".[api,sdk,kafka]"`, or only Docker |
| Rules from natural language | add `ai`: `pip install -e ".[api,sdk,ai]"` |

### 1. Library, inside your program

You pass the events and the time; the engine returns the matches. No server, no files, no network.

```python
from patternstudio import Engine, Rule

rule = Rule.model_validate({
    "ir_version": 3,
    "id": "two-hot",
    "name": "Two hot readings within a minute",
    "partition_by": ["sensor_id"],
    "pattern": {
        "kind": "sequence",
        "within_ms": 60_000,
        "steps": [{
            "event": {"kind": "event", "alias": "hot",
                      "where": {"kind": "cmp", "field": "temp", "op": ">", "value": 80}},
            "quantifier": {"min": 2, "max": 2},
        }],
    },
})

engine = Engine()
engine.add_rule(rule)

events = [
    (1_000, {"sensor_id": "s1", "temp": 85}),
    (2_000, {"sensor_id": "s2", "temp": 95}),
    (3_000, {"sensor_id": "s1", "temp": 91}),
]
for n, (ts_ms, event) in enumerate(events):
    for match in engine.on_event(event, ts_ms=ts_ms, event_id=str(n)):
        print(match.rule_name, match.partition_key)
```

It prints `Two hot readings within a minute ('s1',)`. Rules that wait for something that does not happen also
need `engine.on_watermark(ts_ms)`, which says how far time has moved on.
[examples/embedded_library.py](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/examples/embedded_library.py) shows it:

```
python examples/embedded_library.py
```

### 2. One server

Start it as in the [quick start](#quick-start-in-60-seconds). Besides the console, it has an HTTP API and a Python client.
Run these in another terminal while the server is running. The pauses are for the [Kafka mode](#3-kafka); one server
needs none.

**With curl:** create a rule, send two events and read the alert.

```bash
curl -X POST http://127.0.0.1:8000/v2/rules \
  -H "Authorization: Bearer dev-token" -H "Content-Type: application/json" \
  -d '{"ir_version": 3, "id": "hot", "name": "Hot sensor", "severity": "critical",
       "partition_by": ["sensor_id"],
       "pattern": {"kind": "event",
                   "where": {"kind": "cmp", "field": "temp", "op": ">", "value": 80}}}'
sleep 1
curl -X POST http://127.0.0.1:8000/v2/events \
  -H "Authorization: Bearer dev-token" -H "Content-Type: application/json" \
  -d '{"stream": "default", "events": [{"sensor_id": "s1", "temp": 91}, {"sensor_id": "s2", "temp": 60}]}'
sleep 2
curl http://127.0.0.1:8000/v2/alerts -H "Authorization: Bearer dev-token"
```

**With PowerShell:**

```powershell
$api = "http://127.0.0.1:8000/v2"
$auth = @{ Authorization = "Bearer dev-token" }

$rule = @'
{"ir_version": 3, "id": "hot-ps", "name": "Hot sensor (PowerShell)", "severity": "critical",
 "partition_by": ["sensor_id"],
 "pattern": {"kind": "event",
             "where": {"kind": "cmp", "field": "temp", "op": ">", "value": 80}}}
'@
Invoke-RestMethod "$api/rules" -Method Post -Headers $auth -ContentType "application/json" -Body $rule
Start-Sleep 1

$events = '{"stream": "default", "events": [{"sensor_id": "s1", "temp": 91}, {"sensor_id": "s2", "temp": 60}]}'
Invoke-RestMethod "$api/events" -Method Post -Headers $auth -ContentType "application/json" -Body $events
Start-Sleep 2

(Invoke-RestMethod "$api/alerts" -Headers $auth).alerts
```

**With the Python client** (activate the environment in this terminal too):

```python
import time

from patternstudio.sdk import Client

rule = {
    "ir_version": 3,
    "id": "warm-room",
    "name": "Warm room",
    "partition_by": ["sensor_id"],
    "cooldown_ms": 60_000,
    "pattern": {
        "kind": "window",
        "window": {"type": "sliding", "size_ms": 300_000},
        "field": "temp",
        "agg": "avg",
        "op": ">",
        "value": 26,
    },
}
events = [{"sensor_id": "lab", "temp": 25}, {"sensor_id": "lab", "temp": 29}]

with Client("http://127.0.0.1:8000", "dev-token") as client:
    print(client.explain(rule)["summary"])
    print(len(client.dry_run(rule, events)["matches"]), "alert in the test")
    client.rules.create(rule)
    time.sleep(1)
    client.ingest(events)
    time.sleep(2)
    for alert in client.alerts(rule_id="warm-room")["alerts"]:
        print(alert["rule_name"], alert["partition_key"], alert["details"])
```

[examples/api_quickstart.py](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/examples/api_quickstart.py) is a longer tour.

**To receive alerts** in your own programs, ask for them (`GET /v2/alerts`), register a webhook (in **Settings**
or with `POST /v2/webhooks`), or keep the live stream open:

```bash
curl -N http://127.0.0.1:8000/v2/alerts/stream -H "Authorization: Bearer dev-token"
```

### 3. Kafka

The API writes rules and events to Kafka. Workers read them, share the partitions among themselves and write
the alerts to a topic. If a worker stops, another one continues with its saved state. Rules change while events
flow: in a test every worker had a change in about 0.2 s. After a failure the alerts topic can hold an alert twice, with
the same `match_id`; the API, its stream and its webhooks pass it on once.
In processing time a rule counts by the moment at which Kafka stored an event, so events that wait while a worker is
down count when they were stored, not when they are read.

**Everything with Docker:** one broker, two workers and the API, reachable from your computer only. Every connection to
Kafka has TLS and a password, and the workers, the API and your producers each log in as a user that may do only its
own part. The first start builds the images and writes the certificates and passwords into the directory `secrets`,
which git ignores. Stop the server of the quick start first, because both use port 8000. In Git Bash on Windows, add
`--ssl-no-revoke` to the curl commands below, because this CA publishes no revocation list.

<!-- quick-start kafka -->
```bash
mkdir -p secrets
export PATTERNSTUDIO_API_TOKENS=dev-token
docker compose -f docker-compose.runtime.yml up -d --build --wait
```

The API serves HTTPS with a certificate of its own CA, `secrets/ca/api-ca.pem`. Create a rule, send two events and read
the alert:

```bash
curl --cacert secrets/ca/api-ca.pem -X POST https://localhost:8000/v2/rules \
  -H "Authorization: Bearer dev-token" -H "Content-Type: application/json" \
  -d '{"ir_version": 3, "id": "hot", "name": "Hot sensor", "severity": "critical",
       "partition_by": ["sensor_id"],
       "pattern": {"kind": "event",
                   "where": {"kind": "cmp", "field": "temp", "op": ">", "value": 80}}}'
sleep 5
curl --cacert secrets/ca/api-ca.pem -X POST https://localhost:8000/v2/events \
  -H "Authorization: Bearer dev-token" -H "Content-Type: application/json" \
  -d '{"stream": "default", "events": [{"sensor_id": "s1", "temp": 91}, {"sensor_id": "s2", "temp": 60}]}'
sleep 5
curl --cacert secrets/ca/api-ca.pem https://localhost:8000/v2/alerts -H "Authorization: Bearer dev-token"
```
<!-- /quick-start kafka -->

```powershell
New-Item -ItemType Directory -Force secrets | Out-Null
$env:PATTERNSTUDIO_API_TOKENS = "dev-token"
docker compose -f docker-compose.runtime.yml up -d --build --wait
```

The console is at <https://localhost:8000/ui/>; your browser trusts it once you import `secrets/ca/api-ca.pem`. The other commands of
the [previous section](#2-one-server) work here too, with `https://localhost:8000` and that CA: the Python client takes
`Client("https://localhost:8000", "dev-token", verify="secrets/ca/api-ca.pem")`. Keep the pauses: the workers get a new
rule a moment after the API has answered, and an event that comes before it raises no alert, not even later. The alerts
take a moment as well: if the list is empty, ask for them again. This stack splits events by `sensor_id`, so each rule
needs `sensor_id` in its `partition_by`; `PATTERNSTUDIO_API_EVENT_KEY_FIELDS` changes that field. Its events topic holds
several streams, so a rule may join them. The alerts are in a topic as well, which a tool of Kafka reads as the
administrator:

```
docker compose -f docker-compose.runtime.yml run --rm kafka-init kafka-console-consumer.sh --topic patternstudio.alerts --from-beginning --max-messages 1
```

Your programs on this computer reach Kafka at `127.0.0.1:29092` as the user `producer`, which may only write events:
`secrets/producer.properties` holds its login, for `PATTERNSTUDIO_KAFKA_CONFIG_FILE` or any client based on librdkafka.
[Docker compose](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/docs/runtime.md#docker-compose) gives the settings of a Java client.

Stop it with the first command, or with the second one to delete its data as well. Both keep `secrets`:

```
docker compose -f docker-compose.runtime.yml down
docker compose -f docker-compose.runtime.yml down -v
```

**On several machines:** use the three machines of `docker-compose.ha.yml`, below. Its profile `worker` adds workers on
further machines, which log in as a user of their own. A partition moves between machines with its open sequences and
windows.

**With your own Kafka:** create four topics. Replace `127.0.0.1:29092` by the address of your broker, and use
`--replication-factor 3` if you have three brokers or more. The events topic gets the time at which the broker
stored each event (`LogAppendTime`).

```
kafka-topics.sh --bootstrap-server 127.0.0.1:29092 --create --topic patternstudio.events --partitions 3 --replication-factor 1 --config message.timestamp.type=LogAppendTime
kafka-topics.sh --bootstrap-server 127.0.0.1:29092 --create --topic patternstudio.alerts --partitions 3 --replication-factor 1
kafka-topics.sh --bootstrap-server 127.0.0.1:29092 --create --topic patternstudio.rules --partitions 1 --replication-factor 1 --config cleanup.policy=compact
kafka-topics.sh --bootstrap-server 127.0.0.1:29092 --create --topic patternstudio.state --partitions 6 --replication-factor 1 --config cleanup.policy=compact --config segment.ms=600000 --config segment.bytes=67108864 --config min.cleanable.dirty.ratio=0.1
```

The rules and the state must be compacted (`cleanup.policy=compact`), or Kafka deletes them after some days; a worker checks this when it
starts. The events topic must not be compacted. With fewer than three brokers, set `transaction.state.log.replication.factor=1` and
`transaction.state.log.min.isr=1` in the configuration of the broker, because the state is saved in transactions.

Install the `kafka` extra (`pip install -e ".[api,sdk,kafka]"`). Then start one or more workers, on as many machines as you like, and one API:

```bash
python -m patternstudio.runtime worker --bootstrap 127.0.0.1:29092 --events patternstudio.events=default --state-topic patternstudio.state
```

(Workers on one machine can also share a directory: `--state-dir state` instead of `--state-topic`.) A worker ends when something
is wrong that it cannot repair, so run it under something that starts it again, such as systemd or Docker. With
`--shared-events` in place of `--events`, and `--shared-events-topic` for the API, one topic holds several streams.

In another terminal:

```bash
export PATTERNSTUDIO_API_TOKENS=dev-token
export PATTERNSTUDIO_API_EVENT_KEY_FIELDS=sensor_id
python -m patternstudio.api serve --bootstrap 127.0.0.1:29092 --db rules-kafka.db
```

```powershell
$env:PATTERNSTUDIO_API_TOKENS = "dev-token"
$env:PATTERNSTUDIO_API_EVENT_KEY_FIELDS = "sensor_id"
python -m patternstudio.api serve --bootstrap 127.0.0.1:29092 --db rules-kafka.db
```

Your producers can write to the events topic directly: one JSON object per message, with the same key for all
events that a rule groups together. [docs/runtime.md](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/docs/runtime.md) explains keys, time, TLS and
SASL, metrics and what happens when something fails.

### 4. Three machines

`docker-compose.ha.yml` runs on each of three machines a Kafka broker, workers and an API, with TLS, passwords and
permissions. When one machine fails, the others go on and nothing that they confirmed is lost; when a second one
fails, everything waits until one of the two is back. The APIs keep rules, versions, streams and webhooks in the
topic `patternstudio.config` (`serve --config-topic`), so each one takes changes and the others have them a moment
later. Put a load balancer in front of them, or give the Python client all three addresses:

```python
with Client(["https://node1:8000", "https://node2:8000", "https://node3:8000"], token, verify="ca.pem", timeout_s=40) as client:
    ...
```

`timeout_s=40` is longer than the 30 s that these APIs wait for Kafka to confirm events (`INGEST_TIMEOUT_S`); with the
default of 15 s the client could give up before it learns which events were stored.

The guide, from the certificates to a lost machine, is
[Three machines](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/docs/high-availability.md). It also explains
the upgrade from 2.0, and the move from the one broker of `docker-compose.runtime.yml` to three.

## Rules from natural language

This is optional and off by default. With it, you can write in the console:

> Three failed logins of the same user and then a successful one, all in 5 minutes. The field status is
> failure or success

Then ask for changes: "make it critical", "at most one alert every 10 minutes". The pictures above were made with
the stand-in of the demo, which answers with one fixed rule, not with a model. Name the fields of your events, because the model does not
know them. **Read the explanation before you save**: the model can misunderstand you. It never saves or activates a
rule by itself.

It uses Google Gemini and needs your own API key. Your sentence, and the rule to change, are sent to Google.

```bash
pip install -e ".[api,sdk,ai]"
export PATTERNSTUDIO_API_TOKENS=dev-token
export PATTERNSTUDIO_API_AI_PROVIDER=gemini
export GEMINI_API_KEY=your-key
python -m patternstudio.api serve --embedded --db rules.db
```

```powershell
pip install -e ".[api,sdk,ai]"
$env:PATTERNSTUDIO_API_TOKENS = "dev-token"
$env:PATTERNSTUDIO_API_AI_PROVIDER = "gemini"
$env:GEMINI_API_KEY = "your-key"
python -m patternstudio.api serve --embedded --db rules.db
```

The same from Python:

```python
from patternstudio.sdk import Client

with Client("http://127.0.0.1:8000", "dev-token") as client:
    answer = client.ai_generate("alert when the temp of a sensor_id is above 80 twice in one minute")
    print(answer["valid"], answer["rule"])
```

The default model, `gemini-3.5-flash-lite`, was tried by hand with a few sentences in English and Spanish. How
often it is right has not been measured. Other providers can be added in code; see
[AI generation](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/docs/api.md#ai-generation).

## Configuration

The server is configured with environment variables. The most used ones:

| Variable | Default | What it does |
|---|---|---|
| `PATTERNSTUDIO_API_TOKENS` | none | the accepted tokens, separated by commas: `name:scope+scope:secret`, or a token without `:`, which may do everything. Without any, every request for data is refused |
| `PATTERNSTUDIO_API_DB` | in memory | the file with the rules, like `--db` |
| `PATTERNSTUDIO_API_CONSOLE` | `true` | `false` turns the web console off |
| `PATTERNSTUDIO_API_AI_PROVIDER`, `GEMINI_API_KEY` | none | `gemini` and your key, for rules from natural language |
| `PATTERNSTUDIO_API_AI_MODEL` | `gemini-3.5-flash-lite` | the Gemini model |
| `PATTERNSTUDIO_API_EVENT_KEY_FIELDS` | none | with Kafka: the fields that make the message key. The compose file sets `sensor_id` |
| `PATTERNSTUDIO_API_INGEST_TIMEOUT_S` | `10` | with Kafka: how long a request waits for the broker to confirm its events |
| `PATTERNSTUDIO_API_STATE_TTL_MS` | never | one server: forget keys without events for this long. Set it if new keys keep coming and a sequence has no `within_ms` |
| `PATTERNSTUDIO_API_MAX_STATE_BYTES` | 60 % of the container's memory limit | one server: the most memory the open windows and sequences may take; past it the keys updated longest ago are dropped and counted |
| `PATTERNSTUDIO_API_CORS` | none | web origins that may call the API |
| `PATTERNSTUDIO_KAFKA_*` | none | how to connect to Kafka: TLS, user, password |

`serve` also takes `--host` (`127.0.0.1`), `--port` (`8000`), `--tls-cert FILE --tls-key FILE` or `--tls-self-signed`
to serve HTTPS, and `--config-topic` for [several instances](#4-three-machines). On an address that is not loopback,
`0.0.0.0` included, it serves HTTPS only, unless `--insecure-http` says that a proxy in front ends TLS. Every option is in `--help`:

```
python -m patternstudio.api serve --help
python -m patternstudio.runtime worker --help
```

All variables and limits are in [docs/api.md](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/docs/api.md#limits). For real use, take a long random token:

```
python -c "import secrets; print(secrets.token_urlsafe(32))"
```

## Guarantees

Each guarantee names the tests that prove it.

- **Scopes.** Tokens carry scopes (`read`, `ingest`, `write`, `metrics`, `admin`): a token for ingestion cannot change rules. Proof: [`test_one_scope_allows_nothing_else`](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/tests/unit/api/test_scopes.py), [`test_every_route_has_a_scope`](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/tests/unit/api/test_scopes.py).
- **HTTPS.** The server never speaks plain HTTP beyond localhost unless you ask for it with `--insecure-http`. Proof: [`test_option_matrix`](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/tests/unit/api/test_tls_options.py).
- **Kafka.** Every Kafka listener of the Compose files has TLS and passwords, and each user may do only its own part. Proof: [`test_every_published_port_refuses_strangers`](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/tests/integration/test_stack_ports.py), [`test_runtime_acls_deny_by_default`](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/tests/unit/test_compose_files.py), [`test_acls`](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/tests/integration/test_ha_stack.py).
- **One server keeps its state.** With `--db` a graceful restart loses nothing. After a crash, rules, webhooks and every alert that anybody received are kept, and open windows and sequences go back by about 5 s at most (`PATTERNSTUDIO_API_SNAPSHOT_INTERVAL_S` and one batch). Proof: [`test_crash_keeps_what_was_promised`](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/tests/integration/test_one_server_crash.py), [`test_a_graceful_stop_keeps_every_alert`](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/tests/unit/api/test_sqlite_persistence.py).
- **No alert is lost.** Each alert has a stable `match_id`. The API, its alert stream and its webhooks drop repeats, and a receiver gets the `match_id` as `Idempotency-Key`. Proof: [`test_worker_killed`](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/tests/integration/test_v3_faults.py), [`test_network_cut_between_save_and_commit`](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/tests/integration/test_v3_faults.py), [`test_streaming_equals_the_reference_rule`](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/tests/unit/runtime/test_alert_dedup.py).
- **Resent events count once.** A batch sent again with the same `Idempotency-Key` within 10 minutes counts once (up to 200 000 keys per worker or server); the Python client sends batches again by itself. Events without a key are delivered at least once. Proof: [`test_api_cut_during_ingestion_with_sdk_retries`](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/tests/integration/test_v3_faults.py), [`test_one_server_counts_a_resent_batch_once`](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/tests/unit/api/test_ingest_api.py), [`test_repeat_within_the_window_by_append_time_is_dropped`](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/tests/unit/runtime/test_worker_event_dedup.py).
- **Time.** Processing time and event time work in every mode, one server included. With Kafka the clocks of the brokers count: keep them on NTP. Proof: [`test_one_server_equals_a_worker_with_event_time`](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/tests/unit/api/test_embedded_event_time.py), [`test_the_cases_reach_every_kind_of_alert_and_late_events`](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/tests/unit/api/test_embedded_event_time.py), [`test_the_watermark_survives_a_restart`](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/tests/unit/api/test_embedded_event_time.py).
- **Any key, several topics.** With `--config-topic` a rule can read several topics and key its events by any field: routers copy them into a topic keyed for the rule, at the cost of one extra hop. Proof: [`test_routed_rules_through_a_failing_router`](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/tests/integration/test_routed_rules.py), [`test_router_killed`](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/tests/integration/test_v3_faults.py).
- **Bounds.** Each rule states how many events a repeating step may hold. An overflow is reported in a metric, in the dead-letter topic and on the rule, never in silence. Proof: [`test_overflow_is_reported`](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/tests/unit/engine/test_run_event_cap.py).
- **Regular expressions.** Every pattern that RE2 supports is accepted, and a search takes time at most proportional to the length of the text times the size of the pattern. Backreferences and lookaround are refused, with the construct and its position. Proof: [`test_every_pattern_re2_supports_is_accepted`](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/tests/unit/engine/test_re2.py), [`test_unsupported_constructs`](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/tests/unit/engine/test_re2.py), [`test_corpus_under_10_ms_per_event`](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/tests/unit/engine/test_re2.py).
- **State.** The memory of the open state is measured per key. A memory limit per worker, and per server, sheds the keys updated longest ago, and says so in metrics, the dead-letter topic and the health check. Proof: [`test_estimate_within_20_percent_of_rss`](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/tests/unit/engine/test_state_shedding.py), [`test_each_shed_key_is_counted_and_recorded`](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/tests/unit/engine/test_state_shedding.py), [`test_health_warns_while_shedding`](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/tests/unit/engine/test_state_shedding.py), [`test_one_server_sheds_counts_and_keeps_the_incidents`](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/tests/unit/engine/test_state_shedding.py).
- **Signed webhooks.** Each delivery is signed and time-stamped, every attempt anew. A webhook registered with 2.1 is signed once it has a secret. Proof: [`test_every_attempt_signed_with_a_new_t`](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/tests/unit/api/test_webhook_delivery.py), [`test_vector_in_docs_matches`](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/tests/unit/runtime/test_webhook_signing.py), [`test_rotation_of_an_unsigned_webhook`](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/tests/unit/api/test_webhooks_api.py).
- **Secrets at rest.** The secrets of webhooks are encrypted in the config topic and in the SQLite file: whoever holds the key file and the data has them. Proof: [`test_dump_has_no_secret`](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/tests/unit/api/test_config_secrets.py), [`test_secret_not_in_the_file`](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/tests/unit/api/test_sqlite_persistence.py).
- **Signed rules.** Workers with the public key of the APIs, as in both Compose files, run only rules that an API signed. Proof: [`test_refused`](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/tests/unit/runtime/test_rule_feed.py).

What stays limited, with the numbers: [docs/runtime.md](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/docs/runtime.md) (workers, time, [Capacity](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/docs/runtime.md#capacity)),
[docs/api.md](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/docs/api.md#limits) (the limits of the API) and [docs/high-availability.md](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/docs/high-availability.md)
(three machines). [docs/load-test.md](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/docs/load-test.md) has the method of the load test.

## Documentation

- [docs/api.md](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/docs/api.md): the API, its limits, security and the Python client
- [docs/api/openapi.json](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/docs/api/openapi.json): every route and body
- [docs/runtime.md](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/docs/runtime.md): the Kafka workers, time, and what is not verified
- [docs/high-availability.md](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/docs/high-availability.md): three machines, the upgrades from 2.0 and 2.1 and the move to three brokers
- [CHANGELOG.md](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/CHANGELOG.md): what changed, and what to do before an upgrade
- [CONTRIBUTING.md](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/CONTRIBUTING.md): setup, tests and the console's source
- [SECURITY.md](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/SECURITY.md): how to report a problem, and what is not protected

## Version 1

Version 1 ran on Apache Flink and is no longer developed: its code is at the tag [`v1.0.0`](https://github.com/JesusRosaB/PatternStudio/tree/v1.0.0).
Since 3.0 this repository holds no code of version 1, and the server does not read rules in its format.

## Contact

Questions and ideas: [Discussions](https://github.com/JesusRosaB/PatternStudio/discussions). Bugs:
[Issues](https://github.com/JesusRosaB/PatternStudio/issues). Security problems:
[SECURITY.md](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/SECURITY.md).

## License

MIT. See [LICENSE](https://github.com/JesusRosaB/PatternStudio/blob/v3.0.0b1/LICENSE).

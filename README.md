# PatternStudio

[Español](https://github.com/JesusRosaB/PatternStudio/blob/master/README.es.md) | English

PatternStudio detects patterns in streams of events: a threshold, an aggregate over a time window,
"A and then B within 10 minutes", "an order without a payment". You describe the pattern as a JSON
rule and deploy it while events flow. It is written in pure Python and needs no Java, Flink or Spark.

It can run in three ways, with the same rules and the same engine:

- **as a library**, inside your own program;
- **as one server**, with an HTTP API that matches events in its own process;
- **on Kafka**, with several workers and the API in front of them.

> **Status: pre-release, 2.0.0.dev0.** It has been tested on one machine and with a single Kafka
> broker. Read [what is not verified](https://github.com/JesusRosaB/PatternStudio/blob/master/docs/api.md#what-is-not-verified) before using it in production.
> Version 1, based on Flink, is described under [Legacy v1](#legacy-v1-flink).

## Install

Python 3.12 or later. The package is not on PyPI yet, so install it from a clone:

```bash
git clone https://github.com/JesusRosaB/PatternStudio.git
cd PatternStudio
python -m venv .venv
source .venv/bin/activate        # PowerShell: .venv\Scripts\Activate.ps1
pip install -e ".[api,sdk]"
```

Once it is published this will be `pip install "patternstudio[api,sdk]"`. Keep the quotes: some shells,
zsh among them, give brackets a meaning of their own.

| Extra | Adds |
|---|---|
| (none) | the engine and the rule model, to use as a library |
| `api` | the HTTP server |
| `sdk` | the Python client |
| `kafka` | the workers, and the API in front of Kafka |
| `ai` | rules from natural language |
| `dev` | tests, linter and type checker |

## Quickstart

Start a server that matches events in its own process. The token is a password that you choose.

```bash
export PATTERNSTUDIO_API_TOKENS=dev-token
python -m patternstudio.api serve --embedded
```

```powershell
$env:PATTERNSTUDIO_API_TOKENS = "dev-token"
python -m patternstudio.api serve --embedded
```

Without `--db rules.db` the rules are lost when the server stops.

### With curl

In another terminal, create a rule, send two events and read the alert:

```bash
curl -X POST http://127.0.0.1:8000/v2/rules \
  -H "Authorization: Bearer dev-token" -H "Content-Type: application/json" \
  -d '{"ir_version": 2, "id": "hot", "name": "Hot sensor", "severity": "critical",
       "partition_by": ["sensor_id"],
       "pattern": {"kind": "event",
                   "where": {"kind": "cmp", "field": "temp", "op": ">", "value": 80}}}'

curl -X POST http://127.0.0.1:8000/v2/events \
  -H "Authorization: Bearer dev-token" -H "Content-Type: application/json" \
  -d '{"stream": "default", "events": [{"sensor_id": "s1", "temp": 91}, {"sensor_id": "s2", "temp": 60}]}'

curl http://127.0.0.1:8000/v2/alerts -H "Authorization: Bearer dev-token"
```

### With PowerShell

```powershell
$api = "http://127.0.0.1:8000/v2"
$auth = @{ Authorization = "Bearer dev-token" }

$rule = @'
{"ir_version": 2, "id": "hot-ps", "name": "Hot sensor (PowerShell)", "severity": "critical",
 "partition_by": ["sensor_id"],
 "pattern": {"kind": "event",
             "where": {"kind": "cmp", "field": "temp", "op": ">", "value": 80}}}
'@
Invoke-RestMethod "$api/rules" -Method Post -Headers $auth -ContentType "application/json" -Body $rule

$events = '{"stream": "default", "events": [{"sensor_id": "s1", "temp": 91}, {"sensor_id": "s2", "temp": 60}]}'
Invoke-RestMethod "$api/events" -Method Post -Headers $auth -ContentType "application/json" -Body $events

(Invoke-RestMethod "$api/alerts" -Headers $auth).alerts
```

### With the Python client

```python
from patternstudio.sdk import Client

rule = {
    "ir_version": 2,
    "id": "two-hot",
    "name": "Two hot readings within a minute",
    "partition_by": ["sensor_id"],
    "pattern": {
        "kind": "sequence",
        "within_ms": 60_000,
        "steps": [
            {
                "event": {
                    "kind": "event",
                    "alias": "hot",
                    "where": {"kind": "cmp", "field": "temp", "op": ">", "value": 80},
                },
                "quantifier": {"min": 2, "max": 2},
            }
        ],
    },
}

with Client("http://127.0.0.1:8000", "dev-token") as client:
    print(client.explain(rule)["summary"])
    client.rules.create(rule)
    client.ingest([{"sensor_id": "s1", "temp": 85}, {"sensor_id": "s1", "temp": 91}])
    for alert in client.alerts(rule_id="two-hot")["alerts"]:
        print(alert["rule_id"], alert["partition_key"], alert["events"])
```

[examples/api_quickstart.py](https://github.com/JesusRosaB/PatternStudio/blob/master/examples/api_quickstart.py) is a longer tour, with validation and a
dry-run. [examples/embedded_library.py](https://github.com/JesusRosaB/PatternStudio/blob/master/examples/embedded_library.py) matches events without a server.

## What a rule can say

| | |
|---|---|
| Conditions | `>`, `<`, `>=`, `<=`, `==`, `!=`, `between`, `in`, `contains`, `starts_with`, `ends_with`, `regex`, `exists`, joined with `and`, `or`, `not` |
| Windows | tumbling, sliding and session, by time |
| Aggregates | `avg`, `sum`, `min`, `max`, `count`, `stddev`, `variance`, `p50`, `p90`, `p95`, `p99`, `rate`, `delta`, `first`, `last`, `distinct_count` |
| Sequences | steps in order within a time, repeated steps, steps that must **not** happen, and comparisons with an earlier step |
| Combinations | `all_of` and `any_of` |
| Output | a severity, the events that matched, and a cooldown between alerts |

`partition_by` keeps separate state for each sensor, user or order. The API also stores the versions
of each rule, explains a rule in words (English or Spanish) and replays past events through it.
Rules in the format of v1 are accepted and converted; [docs/v1-compat-notes.md](https://github.com/JesusRosaB/PatternStudio/blob/master/docs/v1-compat-notes.md)
lists the differences.

## Rules from natural language

Optional. The server sends the text to Google Gemini and returns a rule with its explanation. It never
deploys the rule: read the explanation, then create it. Install the extra and set your own API key
before starting the server:

```bash
pip install -e ".[api,sdk,ai]"
export PATTERNSTUDIO_API_AI_PROVIDER=gemini
export GEMINI_API_KEY=...            # PowerShell: $env:GEMINI_API_KEY = "..."
python -m patternstudio.api serve --embedded
```

```python
from patternstudio.sdk import Client

with Client("http://127.0.0.1:8000", "dev-token") as client:
    answer = client.ai_generate("alert when a sensor is above 80 degrees twice in one minute")
    print(answer["valid"], answer["rule"])
```

The default model, `gemini-3.5-flash-lite`, was tried against the live service with seven sentences in
English and Spanish. That is a check, not a measurement of how often it is right. See
[AI generation](https://github.com/JesusRosaB/PatternStudio/blob/master/docs/api.md#ai-generation).

## Architecture

```mermaid
flowchart LR
    C["SDK or any HTTP client"] --> API["API: rules, events, alerts"]
    API -->|embedded mode| E1["engine in the API process"]
    API -->|Kafka mode| K[("Kafka: events, rules, alerts")]
    P["other producers"] --> K
    K <--> W["workers, one engine per partition"]
    W --> S[("state snapshots")]
```

| Part | What it does |
|---|---|
| `patternstudio.ir` | the rule model and its validation |
| `patternstudio.engine` | matches events; no input, output or clock of its own |
| `patternstudio.runtime` | the workers: partitions, snapshots, recovery. Alerts are delivered at least once, with a stable `match_id` to remove repeats |
| `patternstudio.api` | the HTTP server, the rule store, live alert stream, webhooks and metrics |
| `patternstudio.sdk` | the Python client |
| `patternstudio.nl` | rules from text, and rules explained in words |

To try the Kafka mode with Docker (one broker, two workers and the API, on `127.0.0.1` only):

```bash
export PATTERNSTUDIO_API_TOKENS=dev-token
docker compose -f docker-compose.runtime.yml up -d --build
```

On one Windows machine, which also ran the load generator, each mode accepted about 20 000
events per second with five simple rules. [docs/load-test.md](https://github.com/JesusRosaB/PatternStudio/blob/master/docs/load-test.md) has the method and what
it does not prove.

## Limits and safety

- **Time.** Rules use *processing time* unless they say otherwise: windows and sequences follow the
  moment an event is processed, not its `timestamp`. Old events sent now count as now.
  Test on past events with a dry-run, or use event time on Kafka workers.
- **Clocks that are ahead.** An event dated more than one hour in the future is refused.
- **Long sequences.** A sequence with a step that may repeat without a maximum holds at most 200 events (a
  setting). A longer one is lost, and the log says so.
- **Kafka.** All events that a rule groups together need the same message key and the same topic. The API
  refuses rules that cannot work, such as a sequence over two streams.
- **Regular expressions** are checked before a rule is stored. Those that could take too long are
  refused, harmless ones among them at times.
- **Access.** Every request but the health check needs a token, and every token can do everything. The
  server has no TLS and listens on `127.0.0.1`. Put a reverse proxy in front of it before exposing it.
  Connections to Kafka can use TLS and SASL.
- **Memory only.** Alerts and webhooks are lost when the API stops. In embedded mode, so is the
  state of open windows and sequences.

[docs/api.md](https://github.com/JesusRosaB/PatternStudio/blob/master/docs/api.md) has every limit and how to change it.

## Documentation

- [docs/api.md](https://github.com/JesusRosaB/PatternStudio/blob/master/docs/api.md): the API, its limits, security and the client
- [docs/api/openapi.json](https://github.com/JesusRosaB/PatternStudio/blob/master/docs/api/openapi.json): every route and body
- [docs/runtime.md](https://github.com/JesusRosaB/PatternStudio/blob/master/docs/runtime.md): the Kafka workers
- [docs/load-test.md](https://github.com/JesusRosaB/PatternStudio/blob/master/docs/load-test.md): measured throughput and latency
- [CHANGELOG.md](https://github.com/JesusRosaB/PatternStudio/blob/master/CHANGELOG.md): what changed since v1
- [CONTRIBUTING.md](https://github.com/JesusRosaB/PatternStudio/blob/master/CONTRIBUTING.md) and [SECURITY.md](https://github.com/JesusRosaB/PatternStudio/blob/master/SECURITY.md)

## Legacy v1 (Flink)

Version 1 ran on Apache Flink and had a web interface. It is no longer developed. Use the tag
[`v1.0.0`](https://github.com/JesusRosaB/PatternStudio/tree/v1.0.0), whose README explains it. Its code is
still in this repository (`api/`, `flink_job/`, `frontend/` and the other `docker-compose*.yml` files); the
web interface works only with it, not with the v2 API.

## Contact

Questions and ideas: [Discussions](https://github.com/JesusRosaB/PatternStudio/discussions). Bugs:
[Issues](https://github.com/JesusRosaB/PatternStudio/issues). Security problems: [SECURITY.md](https://github.com/JesusRosaB/PatternStudio/blob/master/SECURITY.md).

## License

MIT. See [LICENSE](https://github.com/JesusRosaB/PatternStudio/blob/master/LICENSE).

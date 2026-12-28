# Changelog

## 2.0.1 (2026-12-28)

Update from 2.0.0 if you run the Kafka workers with rules partitioned by values that keep coming, such as order numbers:
2.0.0 gets slower for hours, until its alerts come late and its memory is full. In our run of 24 h no alert was false or repeated, but a fifth
of them had not come yet at the end. When events wait longer than the `within_ms` of an absence, there can also be false ones.

Saved state of 2.0.0 is read. Update every worker of a group at the same time.

**If the workers have fallen behind, set `PATTERNSTUDIO_WORKER_MEMORY=1536m` before the first start of 2.0.1**, until they have caught up.
In our test with the old limit of 512 MB the system stopped the worker (exit code 137) five times in a loop before it caught up, and some
229 000 orders gave their alerts again, with the same `match_id`. With 1.5 GB a worker read the same events without a stop. If the waiting events do not
matter, start with new topics and another group instead. Either way, orders that are open during the change can alert falsely: 187 false
absences in that test, next to 115 000 real ones, with a limit of 20 s. See [Capacity](docs/runtime.md#capacity).

### Fixed

- **State that no longer matters is dropped.** A window or a cooldown of a key that did not come back stayed until the state TTL
  (a day in the Compose files). It now goes when it is over, a minute later at most in processing time. The alerts are the same. With
  `--event-time`, there is one exception for rules in processing time: an event that comes later than the
  watermark allows no longer finds a window that had already ended.
- **Saving state no longer takes all the time of a worker.** With much state a partition is saved less often, so that saving takes about a tenth of the time:
  after 30 s at the latest, unless saving everything takes more than 15 s. After a crash more events may be replayed. For rules in processing time that are
  shorter than the time since the last save, downtime included, a replay can give false alerts; `--event-time` avoids them.
- **A worker could believe that it had every rule change** when the only broker that said how far the rules topic reaches was cut off from the
  others. Now a majority has to say it.
- **The health check of Kafka in the Compose file** started a Java machine every 5 s: a third of a core on a fast computer, all the time, and
  more on a small one. It now sends the same question without Java.
- The guide for several machines says how to load `.env` for `curl`: step 6 answered 401 in a new terminal.

### Added

- `PATTERNSTUDIO_WORKER_MEMORY`: the memory limit of the workers in the Compose files (512 MB if it is not set).
- `/healthz` of a worker answers 503, and the log says it, when the worker uses 90 percent of the memory of its container for a minute, or
  does not keep up with its events for ten minutes.
- Metrics of the workers: `checkpoint_ms`, `checkpoint_pause_ms`, `process_memory_bytes`, `process_memory_limit_bytes`.
- [Capacity](docs/runtime.md#capacity): what a worker can hold, with measured figures.

## 2.0.0 (2026-12-26)

A rewrite. The engine no longer needs Apache Flink: it is a Python package, `patternstudio`, that runs
inside a program, as one server, or as several workers over Kafka.

### Added

- **Rules, version 2** (`patternstudio.ir`): sequences with repeated and forbidden steps, tumbling, sliding
  and session windows, `all_of` and `any_of`, nested conditions, references to an earlier event,
  partitioning by several fields, cooldowns, and processing or event time.
- **Engine** (`patternstudio.engine`) in pure Python, usable as a library, with state that can be saved and
  restored.
- **Kafka workers** (`patternstudio.runtime`): one engine per partition, snapshots, recovery after a crash,
  rules changed while events flow, and alerts delivered at least once with a stable `match_id`.
- **Workers on several machines.** With `--state-topic` the workers keep their state in a compacted Kafka
  topic and need no shared directory; a worker that lost its partitions cannot overwrite the state of the new
  owner. `docker-compose.cluster.yml` (first machine, TLS and a password) and `docker-compose.worker.yml` (the
  others) replace the master and slave files of v1.
- **HTTP API** under `/v2` (`patternstudio.api`): rules with versions, validation, explanation, dry-run on
  past events, ingestion, alerts by query, live stream and webhook, metrics. Every route but the health
  check needs a token.
- **Web console** at `/ui/`, served by the API, in English and Spanish: write a rule in your own words, with
  blocks or as JSON, change it by asking, try it on example events, switch rules on and off, restore an older
  version, and see the alerts live. It needs no Node.js and loads nothing from other hosts.
  `PATTERNSTUDIO_API_CONSOLE=false` turns it off.
- **Python client** (`patternstudio.sdk`).
- **Rules from natural language** through a replaceable provider, off by default, and rules explained in
  English and Spanish.
- A check that refuses regular expressions that could take too long, and limits on every input.

### Changed from v1

- The rules of v1 are accepted by the API and converted. Some give different results on purpose:
  [docs/v1-compat-notes.md](docs/v1-compat-notes.md) lists the differences. The `join` type is not
  converted; write it as a sequence.
- `==` and `!=` compare two texts, or two integers, exactly. v1 compared them as floating-point numbers, so
  two different long ids could be equal, and so were the texts `"1e5"` and `"100000"`. A rule that compares a
  text field with `"100"` no longer matches `"100.0"`.
- A rule with an invalid regular expression is refused when it is added.
- The routes of v1 (`/patterns`, `/ws/alerts`) are not part of the v2 server.
- The web interface of v1 works only with v1. The v2 server has its own.

### For users of a development build (2.0.0.dev0)

- The default model of the Gemini provider is `gemini-3.5-flash-lite`, and the log keeps the HTTP status of a
  failed call.
- Workers and API read the options to connect to Kafka (TLS, SASL) from `PATTERNSTUDIO_KAFKA_*` variables or a
  file. The worker command has `--dead-letter-topic`. The messages of the Kafka library go to the log, at most
  one per minute of each kind.
- A worker that stood still for 5 s or more (a paused container, a sleeping host, a blocked flush) checks that
  it still owns its partitions before it alerts or saves. Before, it could report absences that were already
  cancelled. The pause no longer counts against `within_ms`. The new counter `stalls` shows it.
- A worker gives up on a broker that hangs after 10 s instead of 60 s, for reading events and for sending alerts.
  Before, alerts waited for a minute, and absences could alert although the cancelling event was stored.
- The Compose stack keeps the state of the workers in the topic `patternstudio.state` instead of a shared volume,
  and what Kafka holds in the volume `kafka-data`, so it survives `docker compose down`. Coming from an earlier
  build, open sequences and windows start from zero once. Kafka had no volume before, so the new stack also starts
  without the old events, alerts and dead letters; the API publishes its rules again.
- A restart of the broker no longer stops workers with a state topic. `confluent-kafka` 2.16 hangs then and is excluded, the images use
  2.15.1, and a worker replaces a Kafka client that does not come back from a save, or that no longer finds the state topic after a
  change of leader.
- A worker that hangs ends with exit code 6 after two minutes (`--watchdog-s`), `/healthz` answers 503 before, and the Compose
  files have a health check for the workers and a size limit for the logs.
- A worker refuses to start, with exit code 1, if the state or rules topic would forget its content (`cleanup.policy=delete`) or if the broker
  cannot do transactions. Partitions added to the state topic hide no state, and those added to the rules topic stop the worker.
- A partition that moves waits until its new worker has read every rule change that the previous one knew.
- Workers no longer go on with old rules when the leader of the rules topic is cut off from the other brokers or hangs: each worker asks several
  brokers how far the topic reaches, and reads on from one that has more.
- `/healthz` of a worker answers 503 and the reason when for 30 s it cannot confirm that it has every rule change, or when a partition cannot be read, written or
  saved for a minute (with `--snapshot-every-ms` above that, at the second failed save). Do not use it to restart workers: an outage of Kafka makes all of them unhealthy.
- A worker writes and reads a test record in the state topic when it starts, and names a missing permission.
- A rules topic that was deleted and created again stops the workers instead of leaving deleted rules active. The rules topic must have exactly one partition.
- `GET /v2/alerts` and its stream answer 503 `alerts_unavailable` if Kafka does not let the API read the alerts.
- The guide lists the [permissions](docs/runtime.md#permissions) for a cluster with ACLs.
- An unfinished save of a dead worker delays only the partitions that share its partition of the state topic.
- `python -m patternstudio.runtime delete-state` removes the state of one partition from the state topic.
- The state topic uses the connection options of `--consumer-config` and `--producer-config`.
- On a Windows that is not in English, the text of a network error no longer stops a worker or the API.
- `patternstudio_rules_position` of the API, also after its restart, and `patternstudio_rule_feed_position` of the workers tell
  whether each worker has read the last rule change.
- The workers of the Compose stack forget keys without events for a day (`--state-ttl-ms`).
- A worker that keeps crashing still raises the alerts of quiet partitions.
- Replacing a rule with an equal one adds no version and keeps its open windows and sequences.
- A rule change waits at most 5 s for another one, then answers 503 `rules_busy`.
- `/v2/ai-generate` takes a `rule` and changes it as the text asks.
- Messages of the API are in Spanish for a client that asks for it with `Accept-Language`. The codes do not change.
- `PUT /v2/rules/{id}` takes `expected_version` and `expected_updated_at_ms`, both optional, and answers 409
  `version_conflict` if somebody else changed the rule in between.
- `/v2/dry-run` takes a stream for each event (`streams`), so that rules that join streams can be tried.
- A rule with a non-empty `output` is refused: nothing uses that field yet.
- The dependencies have lower bounds that CI tests. In the Compose stack, images are pinned by digest,
  services have memory limits, and the file systems of the workers and the API are read-only.

### Security

- A worker serves its metrics on `127.0.0.1` by default (`--metrics-host`), to 16 connections at once.
- The Docker Compose files, those of v1 included, publish the ports of services without authentication on
  `127.0.0.1` only. A distributed v1 cluster needs some of them open, as its files explain.

## 1.0.0

The version on Apache Flink, with a web interface. See the tag
[`v1.0.0`](https://github.com/JesusRosaB/PatternStudio/tree/v1.0.0).

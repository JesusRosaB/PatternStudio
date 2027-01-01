# Changelog

## 3.0.0 (unreleased)

This section is not complete yet. It lists the differences in matching from 2.1.0 that the upgrade allows.

### Rules that match differently after the upgrade

- **No coercion between types (R9).** A text is never read as a number, so `"75"` no longer equals `75`, and a
  number is never searched as text, so `contains "7"` no longer matches `75`. A boolean is not a number: `true` does not equal `1`, and `true > 0` does not hold.
  `in` compares the members of its list with `==`, not their text, so `5` is in `[5.0]`.
- **Comparisons need numbers (R10).** `>`, `>=`, `<`, `<=` and `between` need numeric values. A stored rule version
  with another value never matched anything in 2.1; after the upgrade it is kept and listed as broken, not deployed.
- **`rate` spans numbers only (R11).** A window no longer keeps an entry for a value that is not a number, so
  `rate` spans the time between its first and its last numeric entry.
- **Run bound of upgraded rules (P6).** A repeating step of an upgraded rule without its own `max_run_events`
  holds up to 1000 events, the default of 3.0, where 2.1 held 200.

## 2.1.0 (not released yet)

PatternStudio for production: it keeps working, and loses nothing that it confirmed, when one of three machines
fails. It stays as light as 2.0: the same two images and nothing besides Kafka. Four things are new:

- **Three machines** without a single point of failure: `docker-compose.ha.yml`, with three Kafka brokers, TLS,
  passwords and permissions. The guide is [docs/high-availability.md](docs/high-availability.md).
- **Several API instances** that share rules, versions, streams and webhooks through a Kafka topic
  (`--config-topic`), behind a load balancer or a client with several addresses.
- **Broker time.** In processing time, the moment at which Kafka stored an event replaces the moment at which
  a worker read it.
- **Several streams in one events topic** (`--shared-events`), so that a rule can join streams on Kafka.

Delivery is still **at least once**: a repeated alert has the same `match_id`.

### Before you upgrade from 2.0

Read [Upgrade from 2.0](docs/high-availability.md#upgrade-from-20) first. It has six steps, and each one can wait for days.

- **The order matters, and nothing checks it.** Back up the SQLite file and grant the new permissions first. Then
  replace **every** worker, also those on other machines, then switch the events topic to broker time, then the API.
  With Compose, every worker must be 2.1 before any API of 2.1 starts. A worker of 2.0, or one without
  `--shared-events`, accepts a rule that joins streams which it is not given, and can raise false absences after a
  partition moves.
- **Grant `Write` on the events topic to the workers before you replace them**: a worker of 2.1 writes time markers
  into it, and ends with code 1 if it cannot while the topic has append times. Workers of 2.0 in the same group put
  those markers into the dead-letter topic, which is harmless. Other programs that read the events topic see records
  without a value, one when each worker starts and when an absence is due, and must ignore them.
- **Broker time changes cooldowns and absences after outages.** From step 3 rules count by the time at which Kafka
  stored the events, not by the time at which a worker read them. After a pause or an outage of the workers, events
  that waited count in the windows in which they were stored; a cooldown no longer swallows a backlog of an hour, so
  more alerts come; absences are no longer postponed by the downtime, and all that are due alert at once; a payment
  stored after the limit of its order no longer cancels the absence, also if the worker was down meanwhile. Users
  notice. The table in [The time setting of the events topic](docs/runtime.md#the-time-setting-of-the-events-topic)
  has every construct. There is no way back to 2.0 after that step without losing open sequences and windows. Switch
  only with the workers running and caught up (no lag); a backlog at the switch still counts partly the old way, once.
- **A compacted events topic with `LogAppendTime` is refused**: markers have no key.
- **Topics that delete old records** (`cleanup.policy=delete`) judge age by the time in each record. A producer whose clock
  is far behind writes records that Kafka can delete soon after a broker restart, long before the retention time.
  With `LogAppendTime`, which the events topic now has, the broker sets the time.
- **The alerts topic may have at most 48 partitions**: the cursor of an alert holds a position for each partition.
- **The webhooks topic** (`--webhooks-topic`, `patternstudio.webhooks`, 12 partitions, compacted) is new, with Read and
  Write on it and Read on the group `patternstudio-api-webhooks`. **Each deployment needs a webhooks topic of its own.**
  Webhooks of 2.0 were only in memory: register them again after the import.
- **Load balancers check `GET`, `HEAD` or `OPTIONS /v2/ready`**, without a token, not `/v2/health`.
- **Webhook receivers** get the header `Idempotency-Key` with the `match_id`: remove repeats by it. Alert on the three
  metrics of webhook delivery: `webhook_oldest_undelivered_seconds`, `webhook_dropped_total` and `webhook_lost_total`
  ([Logs and metrics](docs/api.md#logs-and-metrics)), and on `webhook_delivery_up` of 0.
- **The Python client no longer uses `HTTP_PROXY` and the other proxy variables** of the environment. Pass your own
  `httpx.Client` to use a proxy.
- **A rule such as `any_of(default, "cámara 1")`** works with `--events`, but with a shared topic the stream name is
  refused, and the rule is marked `failed`.
- `INGEST_TIMEOUT_S` of 2 s or less turns off the limit for late partitions (below).
- **A snapshot in a state topic above 256 MiB** (unpacked) is refused: one of 2.0 loads as corrupt, and its partition
  starts again from the committed offset without its open runs. Only workers whose memory limit was raised well above
  the default 512 MiB can have such snapshots: start them with a `--max-snapshot-bytes` above the size of their state.
- **Reload every tab of the web console** that was opened on a 2.0 API before it became 2.1 with `--config-topic`:
  such a tab does not show that alerts were skipped (a `gap`) until it is reloaded.

### Added

- **Three machines** (`docker-compose.ha.yml`, `deploy/ha/`): scripts for the certificates and passwords, a check of
  the clock before Kafka starts, permissions for every user, and examples for HAProxy and nginx in front of the APIs.
  The guide covers the firewall, clocks, power cuts, a lost or replaced machine and the renewal of certificates.
- **A move from one broker to three** ([From one broker to three](docs/high-availability.md#from-one-broker-to-three)),
  with a way to run both clusters side by side so that open sequences and windows are not lost.
- **API options:** `serve --config-topic`, `--webhooks-topic`, `--shared-events-topic`, `--import-db`,
  `--import-allow-removals`, `--tls-cert` and `--tls-key` (HTTPS, TLS 1.2 at least), and the command `export-db`
  with `--bootstrap`, `--config-topic` and `--kafka-config-file`.
- **Worker options:** `--shared-events` (several streams in one topic, named by the header `patternstudio-stream`),
  `--stream-field` (the stream from a field of the event), `--certificate` (days left of a certificate file) and
  `--max-snapshot-bytes` (the largest snapshot in a state topic, 256 MiB).
- **The replicated API.** Any instance takes changes, in one order and without lost updates (`expected_version`).
  Answers of changes carry `PatternStudio-Config-Position`; a client that sends it back reads its own changes on
  any instance (503 `not_caught_up` while that one lags). `/v2/ready` says whether an instance may get requests, and
  `PatternStudio-Stale` marks an answer that an instance could not confirm for some seconds. A change that Kafka did
  not confirm in time answers 503 `outcome_unknown`.
- **Import and export.** `--import-db FILE` brings the rules, versions and streams of a 2.0 database into the config
  topic; `export-db` writes a SQLite file back, which 2.0 also opens.
- **Alerts on any instance.** With `--config-topic` the stream ids are cursors, valid on every instance; what is no
  longer in memory is read from the alerts topic.
- **Webhooks that survive a restart**, delivered by one instance at a time, at least once, with retries for an hour.
- **Alerts carry `emitted_at_ms`**, the moment when the worker sent them, next to `ts_ms`.
- **The answer of `POST /v2/events` has `failed`**, the events that are worth sending again, and **`warnings`**, for
  example for a stream name that is not registered.
- **The Python client takes several addresses** and goes on at the next one; `ingest(..., retry_events=True)` sends
  events again that were not stored; it sends the highest config position with each request; `verify=` for a
  private CA.
- **The web console with several instances**: it keeps the config position of the tab, says when an answer is stale,
  and follows alerts by cursor across instances.
- **Ingestion per partition**: while a partition has no leader, events of the other partitions are still stored.
  A partition is late when an event has waited 2 s and it confirmed nothing for 2 s; then at most 64 requests wait
  for it. `PATTERNSTUDIO_API_INGEST_TIMEOUT_S` (10 s) bounds the wait.
- **A limit for the bytes of ingestion requests in flight**: `PATTERNSTUDIO_API_MAX_INGEST_BYTES` (64 MiB; 32 MiB in
  `docker-compose.ha.yml`), counted by `Content-Length` before the body is read. Above it: 503 `ingest_busy` with
  `Retry-After: 1`. The queue of the events producer holds at most twice that (`queue.buffering.max.kbytes`).
- Metrics of the workers: `append_time_steps_back`, `time_markers_written`, `time_marker_errors`,
  `events_without_rule`, `foreign_stream_events`, `partitions_broker_time`, `broker_clock_difference_ms`. Metrics of the API:
  `config_foreign_rule_records_total`, `config_records_unknown_total`, `config_records_unreadable_total`,
  `config_reader_up`, `topics_not_durable`, `certificate_days_left`,
  `certificate_unreadable`, `webhook_delivery_up` and the three of webhook delivery above.
- A start-up check of replication: `topics_not_durable` counts the topics that would not survive a lost broker.

### Changed

- **Rules that join streams on Kafka** need a shared events topic. With `--events`, the API answers 409
  `streams_not_joinable`.
- **The Compose file of one machine** creates the events topic with `LogAppendTime` and starts workers and API with
  a shared events topic.
- A worker compares the `--max-future-skew-ms` of an event with the time at which Kafka stored it, not with its own
  clock.
- A rules topic that was deleted and made again takes no change: before each change an instance asks for the id of
  the topic.
- A consumer that joins its group and gets no partition, although the topic has some, makes the API not ready, and
  joins again after a minute.
- `--import-db` checks the regexes of every rule as the API does: a rule with an unsafe regex is imported switched off
  and not published.
- The SDK's `rules.delete`, when retried after a lost answer or 503 `outcome_unknown` (not after other 502 or 503
  answers), takes `rule_not_found` as done.

### Fixed

- On Windows a dry-run that ended at the wrong moment could answer 500 instead of its result.
- Fixes of 2.0.1 are all in 2.1.

### Limits

- **At least once.** After a failure an alert can come twice, with the same `match_id`, and a client that sends
  events again after an unknown result can store them twice, so a counting window counts them twice.
- **Per instance**: the limits of the assistant, of dry-runs, of connections, and the metrics belong to each API
  instance.
- **`rate`.** Events that a producer sends together get one append time, so a window that holds a single batch has a
  length of 0 and a `rate` of 0.0; use `count` for bursts. Without append times (`CreateTime`, or one server) events
  that waited are read as a burst, and `rate` is far too high after a stall or a takeover.
- **An outage of Kafka delays events**, and with them their append times: use a `within_ms` of at least 60 s.
- **Clocks.** Results depend on the clocks of the brokers. One that is ahead makes absences alert early; one that is
  behind by more than `--max-future-skew-ms` makes the workers refuse good events with a `timestamp`. Kafka of
  `docker-compose.ha.yml` does not start while the clock is not synchronised, but a clock that goes wrong later is not
  noticed.
- **Full loss of power.** Kafka confirms an event when two brokers have it in memory. If all three machines lose power
  in the same moment, the last confirmed moments can be lost. A UPS for one machine avoids it.
- **A broker cut off from the others** that keeps its connections to clients: after 20 s without progress the events
  consumer of a worker connects again to the new leader (`source_reconnects`); its alerts come back about 46 to 52 s
  after the cut in the tests, instead of at the end of the cut. No event is lost. Not tested: a group coordinator on
  the cut broker (two workers could read the same partition for a while, with the same `match_id`s). The alerts
  producer can also stay on a stale leader for a few seconds; the worker sends again what was not confirmed.
  ([When a broker is cut off](docs/runtime.md#when-a-broker-is-cut-off).)
- **The SDK does not send `POST /v2/events` again** when the API closes an idle connection just as the request is
  sent (`Server disconnected without sending a response`), because that call has no `Idempotency-Key` and a second
  send could store the events twice. Reads, `PUT`, `DELETE` and streams do retry. Use `retry_events=True` if
  duplicates are acceptable.
- **The API of `docker-compose.ha.yml` serves HTTPS with the key of the broker** of its machine (`node.key`). Code that runs
  in the API could pretend to be that broker to Kafka clients; separate CAs for the API and the brokers are not part of
  2.1 ([What you need](docs/high-availability.md#what-you-need)).
- **Webhook deliveries are not signed** (no HMAC of the body and time). A receiver can check only a header registered
  with the webhook, and a captured request can be replayed. `http://` webhooks are still taken, with a warning in the
  log, and send that header in clear text: use `https://`.
- [What is not verified](docs/runtime.md#what-is-not-verified) lists what has not been run yet, the runs on the lab
  machines among them.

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

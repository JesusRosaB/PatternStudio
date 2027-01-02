# Changelog

## 3.0.0b1 (not released yet)

PatternStudio 3.0 secures every connection and every stored secret, keeps the state of one server over a restart, drops
repeated alerts and resent events at every consumer, runs rules over several topics and with any key, runs regular
expressions on RE2, and bounds the state of each worker. The engine compares values without converting their types,
and rules are written in format 3. The [Guarantees](README.md#guarantees) of the README list what 3.0 promises, each
with the tests that prove it. Delivery stays at least once: no alert is lost, each has a stable `match_id`, and the
API, its alert stream, its webhooks and the Python client drop repeats; an `Idempotency-Key` makes a resent batch of
events count once.

### Breaking changes

- **Version 1 is gone**: its rule format, `compile_v1`, `UnsupportedV1Rule`, the Flink stack, the v1 API and console,
  and `PATTERNSTUDIO_API_V1_KEY_FIELD`, which is no longer read. A body in another format than 2 or 3 gets 422
  `unknown_rule_format`; `POST /v2/rules/validate` answers 200 with `valid: false` and the same message. The tag
  `v1.0.0` keeps that code.
- **Rules are written as `ir_version: 3`.** The API, the SDK, the console, the templates and `export-db` write format
  3. A body of format 2 is still taken and upgraded (the answer says `"upgraded_from": 2`), and the rules that 2.x
  stored are read and upgraded each time, never rewritten.
- **New tumbling and session windows alert once, when they close** (`"emit": "on_close"`, with the end of the window
  as `ts_ms` and its last event bound). Sliding windows, and the windows of upgraded rules (`"emit": "every_event"`),
  alert at every event as in 2.1. The `op` of a window is one of `>`, `>=`, `<`, `<=`, `==`, `!=` and `between`.
- **No comparison converts a type.** The text `"75"` is not the number 75, `true` is not 1, `contains "7"` does not
  match the number 75, and `in` compares the members of its list with `==`.
- **Operators need literals that can match** (422 `invalid_literal`): numbers for `>`, `>=`, `<`, `<=` and `between`,
  a text for `contains`, `starts_with`, `ends_with` and `regex`, a list or a text for `in`, a number for a window. A
  stored rule of 2.x with another literal is kept as a broken version, listed and not deployed.
- **`Rule.output` is removed**, and a window keeps numeric values only: `rate` spans the numeric entries.
- **Each rule states its repeat bound.** A repeating step without `max` holds `quantifier.max_run_events` events,
  1000 by default (2.1: 200 for every rule), at most the cap of the server. The worker option `--max-run-events` is
  replaced by `--max-run-events-cap` (10 000), and `PATTERNSTUDIO_API_MAX_RUN_EVENTS` by
  `PATTERNSTUDIO_API_MAX_RUN_EVENTS_CAP`: a server that finds the old variable refuses to start, and a rule above the
  cap gets 422 `max_run_events_above_cap`. An overflow is reported (below).
- **Regular expressions run on RE2.** Backreferences, lookahead, lookbehind, possessive repeats, atomic groups, `\Z`,
  `(?x)`, comments and patterns that need more than 1 MiB are refused with 422 `regex_unsupported`, naming the
  construct and its position; a rule may have at most 64 regex conditions and 16 000 characters of patterns. `\d`,
  `\w`, `\s` and `\b` match ASCII only, `\s` does not match `\v`, `$` without `(?m)` matches only at the very end, and
  `[[:alpha:]]` is a POSIX class. The code `unsafe_regex` and every limit of the old guard are gone, so patterns that
  2.1 refused, such as the usual IPv4 pattern, are accepted. The rejection `regex field value too long` and
  `info()["regex_fields"]` are gone. A stored rule of 2.x that RE2 refuses, or that is over the budget, is a broken
  version (409 `stored_rule_invalid` when read alone).
- **Tokens have scopes.** `PATTERNSTUDIO_API_TOKENS` and `PATTERNSTUDIO_API_TOKENS_FILE` take
  `name:scope+scope:secret`, with the scopes `read`, `ingest`, `write`, `metrics` and `admin`. Changes need `write`,
  `GET /v2/metrics` needs `metrics`, and a missing scope gets 403 `forbidden`. A token of 2.1 without `:` keeps full
  access, and the start log warns once. **A token of 2.1 that holds `:` changes its meaning**: the start fails, or the
  token silently becomes a named one whose secret is only the text after the second `:`.
- **`serve` refuses an address that is not loopback without TLS** (exit code 2): give `--tls-cert` and `--tls-key`, or
  `--tls-self-signed`, or `--insecure-http` behind a proxy that ends TLS. The API image serves HTTPS with a certificate
  that it makes in its volume. With `PATTERNSTUDIO_API_AUTH_DISABLED=true` it starts only on a loopback address.
- **Webhooks are signed**, and `http://` beyond loopback is refused. A new webhook gets a secret in the answer of its
  creation; each delivery carries `PatternStudio-Signature`. Webhooks of 2.1 have no secret and are delivered unsigned
  until `POST /v2/webhooks/{id}/secret` (scope `admin`) gives them one. An `http://` target beyond loopback gets 422
  `webhook_http_refused`, and existing ones are not delivered, unless `PATTERNSTUDIO_API_WEBHOOK_ALLOW_HTTP=true`.
- **Secrets are encrypted at rest, with a key that you keep.** `--config-topic` needs
  `PATTERNSTUDIO_API_SECRET_KEY_FILE` (exit code 2 without it); the first instance of 3.0 moves the config topic to
  format 2, which instances of 2.1 refuse. One server without the variable makes `FILE.key` next to its database.
- **Workers verify the signatures of rules** when they are given `--rules-public-key`, as in both Compose files, which
  also need the key pair (`PATTERNSTUDIO_API_RULES_SIGNING_KEY_FILE` for the APIs). At its start an API signs again
  only rules and routes whose records a trusted key signed: its own, or for a new pair the one before it
  (`PATTERNSTUDIO_API_RULES_PREVIOUS_PUBLIC_KEY_FILE`); it never signs a rule that only the config topic vouches for.
  The rules of 2.1 are signed in step 3 of the upgrade by one start with `PATTERNSTUDIO_API_RULES_SIGN_UNSIGNED=once`,
  which signs the rules and routes of the config topic only while no record of the rules topic and no route carries
  a signature, and else ends the start with code 2; remove the setting after that start.
- **Metrics and health of the workers need a token beyond loopback.** A worker with `--metrics-host` other than
  loopback needs `--metrics-token-file`, or `--metrics-insecure`. `/healthz` answers JSON, `{"status": ...}`, and its
  `reasons` and `warnings` only to a client with the token.
- **The Compose files changed.** `docker-compose.cluster.yml` and `docker-compose.worker.yml` are removed: extra worker
  machines use the profile `worker` of `docker-compose.ha.yml`. `docker-compose.runtime.yml` has TLS, passwords and
  permissions like the three machines: its first start writes them into `secrets/`, and producers on the host log in
  with `secrets/producer.properties`. `docker-compose.ha.yml` needs two new passwords in the env file,
  `PATTERNSTUDIO_WORKER_EXTRA_PASSWORD` and `PATTERNSTUDIO_ROUTER_PASSWORD`, and runs a router on each machine. Docker
  Engine 28 or later is required; Kafka and `init` check it only when `PATTERNSTUDIO_DOCKER_ENGINE` is passed.
- **The Python client sends batches of events again by default**, with an `Idempotency-Key` (`retry_events=True`):
  after a timeout, a lost connection, 502, 503 or a 202 with `failed`, the whole batch goes again with the same key.
  `retry_events=False` is the behaviour of 2.1. `IngestError.accepted` counts only what a 202 confirmed. Servers older
  than 3.0 ignore the key: the client then sends only `failed` again after a 202, but the whole batch after a timeout, a
  lost connection, 502 or 503, which such a server stores again.
- **Engine snapshots have version 2.** 3.0 reads those of 2.1; 2.1 cannot read those of 3.0, so going back to 2.1
  loses the open windows and sequences once.
- **New dependencies**: `google-re2` in the core package, `cryptography` in the extras `api` and `kafka`.

### Before you upgrade

Read [Upgrade from 2.1](docs/high-availability.md#upgrade-from-21) (three machines) or the part "Upgrade from 2.1" of
[One server](docs/api.md#one-server) first. A Kafka cluster of 2.0 goes through 2.1; a SQLite file of 2.0 can be opened
by 3.0 directly.

- **Run `python -m patternstudio.api upgrade-check` of 3.0 first**, on a copy of the SQLite file, on what `export-db`
  wrote, or on the records of the config topic. It changes nothing and lists, with the fix of each, the rules that
  become broken, numeric comparisons, regexes whose meaning changes, windows that keep alerting at every event, run
  bounds, tokens without scopes or with `:`, `http://` webhooks and settings that are gone. Its exit code is 0 when it
  lists nothing, 1 when it lists something and 2 when it cannot read the file.
- **One tier at a time, never two versions in one tier.** All workers of 2.1 stop before the first of 3.0 starts, then
  all APIs. A worker of 3.0 refuses a group with members of another major version (2.1 shows the client id `rdkafka`),
  and an API of 3.0 does not move the config topic while an older API or worker is in its groups; both end with code 1
  and name the members. Kafka keeps the events meanwhile: alerts are late by the length of the stop, not lost. Every
  Kafka client of 3.0 sets its `client.id` to `patternstudio-worker/<version>` or `patternstudio-api/<version>`, in
  place of one in your Kafka options. `deploy/ha/init.sh` gives the API Describe on the group `patternstudio-worker`,
  Read on the dead-letter topic and Create on the routed topics: step 1 of the guide grants them by hand.
- **Going back.** One server: start 2.1 with `FILE.2.1-backup`, the copy that 3.0 makes at its first start (a file of
  2.0.0 gets that name as well, as both write the same schema; one of schema 1 gets `FILE.2.0-backup`). Kafka: before
  step 3, start the workers of 2.1 again; after it, a new config topic and rules topic, with the export of step 0
  imported. Either way the open windows and sequences are lost once, and changes made with 3.0 are not in the backup.
- **Signing the rules of 2.1 is asked for once.** Start the first API of 3.0 in step 3 with
  `PATTERNSTUDIO_API_RULES_SIGN_UNSIGNED=once`, and start it again without it once its log says that it is done, as
  the guide shows. No API
  signs the unsigned rules of 2.1 without it, and workers with the public key would not run them.
- **Keys.** Keep `PATTERNSTUDIO_API_SECRET_KEY_FILE` (or `FILE.key`) and the key pair of the rules safe, and out of the
  backups of the data. Without the secret key the secrets of the webhooks cannot be read: they must be entered again.
  The plain records that 2.1 wrote stay in the config topic until Kafka compacts it; step 6 of the guide forces that.
- **Webhooks.** Give each webhook of 2.1 a secret, and its receiver the secret, and check the signatures there;
  `patternstudio_webhooks_unsigned` counts those left. Move `http://` receivers to `https://`.
- **Tokens.** Give every token a name and scopes; replace those of 2.1 that hold `:` before the upgrade.
- **Alerts keep their `ts_ms` as their Kafka time.** `retention.ms` of the alerts topic counts from `ts_ms`, so alerts
  of a backfill or of an absence due long ago can be deleted sooner, and a broker with
  `log.message.timestamp.before.max.ms` or `log.message.timestamp.after.max.ms` refuses alerts with a time further off.
- **Monitoring.** `/healthz` of a worker answers JSON; Prometheus needs the token of the workers, of the routers and,
  for `GET /v2/metrics`, a token with the scope `metrics`.
- **Direct producers** may set `patternstudio-event-id` on events; its key has at most 128 characters, a longer one is
  ignored.
- **Memory.** Workers and one server in a container shed state above 60 % of its memory limit. With one or two
  partitions per worker that leaves too little room for a save: set `--max-state-bytes` as
  [The memory limit of the state](docs/runtime.md#the-memory-limit-of-the-state) says.

### Rules that match differently after the upgrade

These are the differences from 2.1.0 that the upgrade allows. The parity tests (`tests/parity`) run the engine of 2.1.0
and of 3.0 on random rules and events, and allow only differences with these labels.

- **No coercion between types (R9).** A text is never read as a number, so `"75"` no longer equals `75`, and a
  number is never searched as text, so `contains "7"` no longer matches `75`. A boolean is not a number: `true` does
  not equal `1`, and `true > 0` does not hold. `in` compares the members of its list with `==`, not their text, so `5`
  is in `[5.0]`.
- **Comparisons need numbers (R10).** `>`, `>=`, `<`, `<=` and `between` need numeric values. A stored rule version
  with another value never matched anything in 2.1; after the upgrade it is kept and listed as broken, not deployed.
  Rules that matched in 2.1 only because it converted values (`contains 7`, `regex 5.0`, `in 3`, a window `== "3"`)
  become broken versions too.
- **`rate` spans numbers only (R11).** A window no longer keeps an entry for a value that is not a number, so
  `rate` spans the time between its first and its last numeric entry.
- **Run bound of upgraded rules (P6).** A repeating step of an upgraded rule without its own `max_run_events`
  holds up to 1000 events, the default of 3.0, where 2.1 held 200. The bound also counts otherwise: 3.0 counts the
  events of one repeating step, up to and including `max_run_events`, where 2.1 dropped a run once all its steps
  together held 200 events. So `max_run_events: 200` on `a+` followed by `b` matches 200 events of `a` and `b`, where
  2.1 matched 199 and `b`.

### Added

- **One server keeps its state** with `--db`: webhooks with their delivery progress, an alert log of the newest
  `PATTERNSTUDIO_API_ALERT_LOG_MAX` alerts (10 000), written before anyone gets them (in one transaction at most
  every 100 ms while alerts keep coming, so an alert may wait that long), and a snapshot of the open windows and
  sequences every `PATTERNSTUDIO_API_SNAPSHOT_INTERVAL_S` (5 s) and at a graceful stop.
- **Repeated alerts are dropped** by the API, its alert stream, its webhooks and the stream of the Python client: an
  alert whose `match_id` came earlier with a `ts_ms` within `PATTERNSTUDIO_API_ALERT_DEDUP_WINDOW_S` (900 s).
  `patternstudio.runtime.dedup.AlertDedup` does the same for your own readers of the alerts topic. Metric
  `patternstudio_alert_repeats_dropped_total`.
- **`Idempotency-Key` on `POST /v2/events`** (1 to 128 characters of `A-Za-z0-9_.:-`, else 422
  `invalid_idempotency_key`; echoed as `idempotency_key`). The API writes `patternstudio-event-id` on each record;
  workers drop a copy seen in the same partition within `--event-dedup-window-ms` (10 minutes, by append time), up to
  `--event-dedup-max-keys` (200 000) keys per worker, and one server does the same in front of its engine. Metrics
  `event_repeats_dropped`, `event_dedup_keys_shed`, `event_ids_invalid`; log and health warning
  `event_dedup_shedding`.
- **Routes: rules over several topics and with any key.** With `--config-topic` a rule that 2.1 refused with
  `partition_key_mismatch` or `streams_not_joinable` gets a route (`"routed": true`); the new command
  `python -m patternstudio.runtime route` copies the events of its sources into `patternstudio.routed.<fields>` in
  Kafka transactions, and workers with `--routed-events` run the rule there, in the order of the sources. The API makes
  at most `PATTERNSTUDIO_API_MAX_ROUTED_TOPICS` (20) routed topics, then 409 `route_limit`. New: 503
  `route_topic_missing`, the `router` service and user of `docker-compose.ha.yml`, the router metrics `router_*`, and
  the dead-letter reasons `route_key_missing`, `route_copy_failed` and `source_not_append_time`.
- **Event time on one server**: `serve --embedded --event-time`, with `--max-out-of-orderness-ms` and
  `--idle-timeout-ms` (or `PATTERNSTUDIO_API_EVENT_TIME`, `_MAX_OUT_OF_ORDERNESS_MS`, `_IDLE_TIMEOUT_MS`), the
  watermark of a worker with `--event-time`. `--lateness-ms` is a deprecated name of `--max-out-of-orderness-ms`. A
  dry-run answers `lint`, with `event_time_suggested` when the events carry a `timestamp`.
- **Overflows are reported**: `patternstudio_run_overflow_total{rule}`, an `overflow` incident in the dead-letter topic
  (one server: in its database), and `overflow: {count, last_ms}` on `GET /v2/rules/{id}` and in the console. The API
  reads the incidents with `--dead-letter-topic`. Validate answers `memory_estimate_bytes`, and the explanation states
  the bound.
- **A memory limit for the state**: `--max-state-bytes` for workers, `PATTERNSTUDIO_API_MAX_STATE_BYTES` or
  `serve --max-state-bytes` for one server, by default 60 % of the memory limit of the container. Above it the keys
  updated longest ago are shed, each counted in `patternstudio_state_keys_shed_total{rule}` and written as a
  `state_shed` incident; `/healthz` warns with `state_shedding`. Gauges `state_bytes` and `state_bytes_limit`.
- **Signed deliveries** (`PatternStudio-Signature: t=...,sha256=...`, `PatternStudio-Match-Id`,
  `PatternStudio-Delivery-Attempt`), rotation with 24 h of two signatures, and `verify_webhook` in the SDK.
- **HTTPS for the API**: `--tls-self-signed` (ECDSA P-256, renewed 30 days before it expires), `--tls-dir`,
  `--tls-name`, `--insecure-http`. `deploy/ha/make-certs.sh` makes a CA of its own for the APIs and the metrics.
- **Secrets at rest**: AES-256-GCM for the URL, headers and signing secrets of webhooks, in the config topic and in
  SQLite; `python -m patternstudio.api rotate-secret-key`, and `--previous-secret-key-file` during a rotation.
- **Signed rules**: Ed25519 signatures on the records of the rules topic and on routes; a worker counts refused
  records in `patternstudio_rule_records_invalid_total{reason="signature"}`.
- **Worker metrics with a token and TLS**: `--metrics-token-file`, `--metrics-tls-cert`, `--metrics-tls-key`,
  `--metrics-insecure`.
- `GET /v2/whoami` and `Client.whoami()`; the console hides what the token may not do.
- `python -m patternstudio.api upgrade-check FILE [--json]`.
- `/healthz` of a worker gives `warnings` (`event_dedup_shedding`, `state_shedding`, `routed_waiting`) to a client
  with the token.
- One server with `--db`: `patternstudio_webhook_log_read_failures_total`, the failed reads of the alerts that the
  webhooks missed. With CORS a page may send `Idempotency-Key` and `Accept-Language`.

### Changed

- The Kafka time of an alert record is its `ts_ms` (2.1: the time of sending).
- `Engine.add_rule` keeps the state of a rule that is added again unchanged, and returns `"kept"`: remove the rule
  first to clear its state.
- Numbers compare with a tolerance of 1e-9, integers exactly, and `!=` holds whenever `==` does not.
- One server and a worker that keep no secret do not load `cryptography`.

### Fixed

- A transaction held open on the events, routed, rules or config topic no longer makes a worker unhealthy or an API
  instance not ready (2.1: after 30 s on the rules and config topics, 60 s on the events): health, readiness and the
  readers of those topics judge progress by the last stable offsets.
- With several events topics, a group that leaves some of their partitions without an owner for a minute, while the
  worker has others, makes it unhealthy (`partial_assignment`), and the worker joins the group again with a new
  consumer. 2.1 did not notice it.

### Tests and CI

- The upgrade from 2.1.0 is tested step by step on three nodes (`tests/integration/test_upgrade_from_2_1.py`, CI job
  `upgrade`), and so is one server of 2.1.0 on the same `--db`; the fault tests of `tests/integration/test_v3_faults.py`
  (CI job `faults`) kill, pause and cut off workers and routers, and cut the answers of the APIs to a client that
  sends again, and find nothing missing, false or repeated at the consumers; the crash test of one server kills it 100 times.
- The suite has no expected failures, and skips only for the platform or a missing Docker. The actions of CI are
  pinned by commit, and Dependabot proposes updates of the actions, the base images, the Python packages and the npm
  packages of the console.
- `tests/benchmarks/compare_2_1.py` compares 3.0 with 2.1.0 on one machine ([Capacity](docs/runtime.md#capacity)).
  Two features cost time that 2.1.0 does not spend: one server with `--db` ingests at 0.57 to 0.78 of the speed of
  2.1.0 on a PC and at 0.21 to 0.63 on a Raspberry Pi 5 with its SD card, because it writes each alert to SQLite
  before it publishes it, and a worker checks every event that carries an id for a resend (0.83 to 0.88 of 2.1.0 with
  light rules). The other measures of throughput are within 5 % of 2.1.0.

## 2.1.0 (2026-12-31)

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

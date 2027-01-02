# PatternStudio v2 runtime guide

Status: 3.0.0b1.

The runtime (`patternstudio/runtime/`) runs the v2 engine over a partitioned event log: a
`worker` consumes events, applies rules deployed through a compacted topic, snapshots its state,
commits offsets after the snapshot and emits matches to a sink. Design background:
`docs/superpowers/specs/2026-12-13-patternstudio-v2-design.md` section 5.4. Throughput numbers:
`docs/decisions/2026-runtime-throughput.md`.

**Broker address.** With the compose files of this repository, use `127.0.0.1:29092` from the host, not
`localhost:29092`. The ports are published on IPv4 only, and some systems try `localhost` as `::1`
first, where nothing listens: connections then time out, not every time.

## What is NOT verified

### 3.0.0b1

Ran by hand on the development PC (Windows 11, Docker Desktop, amd64) between 2026-12-31 and 2027-01-02, each test file on
the change that it tests and again where a later change touched it:

- **One server killed 100 times** (`test_one_server_crash.py`) under 200 events a second: rules and webhooks were kept, no
  alert that the webhook or a reader got was missing from the alert log, and the oldest snapshot at a kill was 4.8 s old.
- **Faults on three brokers** (`test_v3_faults.py`): a worker killed five times, paused for 60 s, cut off between its save and
  its commit (20 rounds, all inside that window), the answers of the APIs cut 12 times while the Python client sent again, and
  the router killed five times. Nothing was missing, false or repeated at the consumers; each test passed twice.
- **The upgrade from 2.1.0** (`test_upgrade_from_2_1.py`) with images built from the tag: the seven steps and the way back,
  three runs in a row; one server of 2.1.0 on the same `--db`, and the SQLite files of 2.0.0 and 2.1.0
  (`test_open_2_x_files.py`). The upgrade from 2.0.0 (`test_upgrade_from_2_0.py`) with the images of 2.1.0.
- **Routes** (`test_routed_rules.py`, the router killed and paused), the ports of both stacks (`test_stack_ports.py`), the
  three nodes (`test_ha_stack.py`), the replicated API (`test_replicated_api.py`), an open transaction
  (`test_open_transaction.py`) and a batch sent again across a worker kill (`test_hot_deploy.py`).
- **Against 2.1.0** on the same PC ([Capacity](#capacity)).

**Not verified yet:**

- **Real machines and arm64**: the soak of 24 hours, the loss of a machine, the upgrade and the capacity of the boards of
  the lab, the extra latency of a routed rule on them, and the memory limits of `docker-compose.ha.yml`.
- **CI on GitHub** has not run the workflow of 3.0. What needs Linux to be proven waits for it: the owners and modes of the
  files in `secrets/` (skipped on Windows), the quick start with the curl of OpenSSL, and the volumes of the runtime stack
  after an upgrade from 2.1.
- Not run for 3.0: `test_ha_faults.py`, `test_certificate_renewal.py`, `test_move_to_three_brokers.py`, and the checks of
  `test_v3_facts.py` (client ids, the Kafka time of alerts).

### 2.1.0

Everything below ran on **one computer** (Windows 11, Docker Desktop, amd64), by hand, between 2026-12-26 and 2026-12-30.
Three "machines" were three sets of containers on it. Each test file ran on the branch of the change that it tests, and again
where a later change touched it; the whole integration suite has not run in one go on the final commit.

- **One broker and three brokers in containers** (`tests/integration/docker-compose.three.yml`, with network cuts): broker time
  and time markers, the switch of the events topic to append times with open sequences and windows, several streams in one
  topic, ingestion while a partition has no leader, the config topic (fencing of its writer, readers, a recreated topic,
  import and export), alert cursors, webhooks of several instances, a consumer that gets no partition, and the check of
  replication at the start. Missing and false alerts were counted against a replay of the events topic, and were 0.
- **Three nodes of `docker-compose.ha.yml`** with TLS, passwords and permissions (`test_ha_stack.py`, 24 tests): the start in the
  order of the guide, alerts from one node to another, the permissions, what the log says about a wrong password, address or key,
  a killed node and one that comes back empty. `test_certificate_renewal.py`: the renewal while 20 events a second arrive, and
  certificates that had expired already.
- **Faults on those three nodes** (`test_ha_faults.py`), under load, a fresh stack for each group: brokers killed (every request
  journal 6 000 of 6 000 stored), cut off from the others with their clients still connected (4 cases), restarted in turn
  (14 400 of 14 400 stored), two of three lost (the rest waited, and was back 24 s after a broker started), a full disk (the broker
  left 9 s after the disk was full and was back 11 s after space was freed), and a run without faults (5 274 health answers and
  18 000 ingestion answers, all good). No accepted event was lost and no alert was false.
- **The upgrade from 2.0.0** (`test_upgrade_from_2_0.py`, [Upgrade from 2.0](high-availability.md#upgrade-from-20)): the six steps
  against the stack of 2.0.0 with 20 events a second, workers of 2.0 and 2.1 mixed for 5 minutes, back to 2.0 once and forward
  again; after each step the alerts equal a replay. One broker.
- **The move from one broker to three** and the side-by-side run (`test_move_to_three_brokers.py`).
- **Load balancers**: HAProxy and nginx of `deploy/ha` in Docker, in front of APIs with TLS (`test_load_balancers.py`).
- **The cost of broker time** against 2.0.0 ([Capacity](#capacity)), on that computer only.

**Not verified yet.** These runs are planned and have not been done; this list changes when they are:

- **Real machines.** Nothing of 2.1 has run on the three physical machines of the lab (arm64): not the loss of a machine by a power
  cut or a network cut, not the soak of 24 hours at 200 events a second with 50 rules, rule changes every minute, 5 webhooks and 5
  streams, and not the load that small machines can take. The memory limits of `docker-compose.ha.yml` are estimates, and so
  are its limits of processes (`pids_limit`, threads included): the real numbers of threads at a peak are still to be counted.
- **arm64**: the images, the benchmark and the upgrade.
- **The mixed upgrade for 60 minutes** (`PATTERNSTUDIO_UPGRADE_MIXED_S=3600`): only 5 minutes ran.
- **The replicated API under faults for 100 rounds with 200 changes** (about 2.3 hours), and its property tests with
  `HYPOTHESIS_PROFILE=random`.
- **CI on GitHub** has never run the workflow of 2.1. Every run above was by hand.
- A real power cut of all three machines, load balancers on a real network, keepalived, and DNS with three addresses.
- A group coordinator on the broker that is cut off, together with the reconnect of the events consumer: two workers
  could read the same partition for a while. Not tested ([When a broker is
  cut off](#when-a-broker-is-cut-off)).

### Runs of 2.0

**Verified against one real broker (2026-12-25), not soaked.** On a Windows host with Docker Desktop
29.10.2, `apache/kafka:3.8.0` single node (KRaft) and `confluent-kafka` 2.15.1, with the state in a Kafka topic:

- `tests/integration` (25 tests, about 10 minutes), nearly always with worker processes:
  - rules deployed while events flow, one of two workers killed: exactly the expected alerts;
  - a worker killed with open absences and pairs, the cancelling events waiting in the topic for longer
    than `within_ms`: no false absence and no lost pair;
  - a worker that blocks for longer than `within_ms` while another one takes its partition: no false absence;
  - a producer whose clock is 9 s behind: no false absence;
  - event-time rules: the same alerts, with the same times, with and without a kill;
  - a rule over two topics is rejected, an event two hours ahead goes to the dead-letter path;
  - a rules topic that was really compacted, including the tombstone of a deleted rule;
  - the API with two workers, and a restart of the API;
  - state in the Kafka topic: snapshots of 3 MB, a frozen worker that wakes up and is refused, a worker that dies in
    the middle of a save, and a partition that moves between workers that share no directory;
  - rules added, changed, disabled, enabled and deleted through the API while events flow to three workers, and
    workers that join, leave and are killed meanwhile: the alerts of the other rules are exactly the expected ones.
    With a separate `--state-dir` for each worker the same test fails, as it should;
  - **the broker restarted twice** under two workers while events flow: exactly the expected alerts, some of them twice, and no
    worker ended. This test also passed with Python 3.13 and 3.14, and with `confluent-kafka` 2.4.0 and 2.16.2;
  - state and rules topics that would forget their content are refused; partitions added to them later lose no state and mix up no rules;
  - a rules topic that is deleted and created again stops the worker, while it runs and at its next start.
- **The compose stack of 2.0 with the workers of a second one** (the two Compose files of 2.x for several machines, which 3.0 removed;
  this run has not been repeated with the profile `worker` of `docker-compose.ha.yml`): separate containers on one computer, each stack with its own network and no shared volume, connected over TLS and a password. Sequences,
  absences and counting windows were open all the time, and every alert was compared with the expected ones:
  - the broker killed for about 33 s, twice: no alert missing or false among 32 091, and 3 percent of them came twice. No container had to
    be restarted, by hand or by Docker;
  - four minutes in which workers were killed, frozen for 30 s, cut from the network for 35 s, added and stopped, while a
    rule changed every 3 s: no alert missing or false among 33 795, and 2 percent came twice;
  - workers with a wrong password or with the certificate of another stack were refused.
- **The steps for several machines of 2.0** (removed in 3.0), in Git Bash and in Windows PowerShell 5.1, with the two stacks on one computer. The rule for
  `DOCKER-USER` was tried in a container that runs Docker. The rule for the Windows firewall was not created.
- A worker whose broker is down for 153 s goes on afterwards, and so does one that starts 40 s before its broker, with a state topic and with a state directory.
- **With an earlier build and `confluent-kafka` 2.16.2, not repeated since:**
  - the compose stack: a stopped worker or API (SIGTERM) exits with code 0, both containers run without root, on a read-only file
    system and with memory limits, and a record that is not JSON reached the dead-letter topic with its reason;
  - clients without TLS or without a login are refused by the stack for several machines of 2.0;
  - a listener with SASL (`SASL_PLAINTEXT`, mechanism `PLAIN`): the API and a worker connected with the
    `PATTERNSTUDIO_KAFKA_*` variables and an alert came through. With a wrong password the worker logged the
    refusal without the password;
  - `scripts/load_test.py` at 5 000 events/s for 60 and 90 s with a killed worker: no alert lost.

**Verified against three brokers (2026-12-25), with the state in a topic.** One laptop, replication factor 3, `min.insync.replicas` 2,
two workers and the API, about 160 events/s through the API (300 in the run of 35 minutes). At the end the events and alerts topics were
read completely and compared with what the API had accepted:

- **Changes of leader.** Four kills of a broker and one freeze, each broker away for 30 to 45 s, among them
  leaders and the coordinator of the group. No accepted event, pair or absence was lost, no absence was false, and
  nothing needed a restart. Alerts of single events came up to 33 s late, absence alerts up to 79 s.
- **Workers killed** 14 times in 12 rounds, twice both at once: the same result, absences up to 42 s late.
- **Workers evicted** by `max.poll.interval.ms` (a blocked main thread) and by `session.timeout.ms` (a
  paused container), for 25 s and for 60 s: they join again by themselves, with the same result. The broker **refuses the commit** of
  a worker that lost its partitions (`UNKNOWN_MEMBER_ID`). See "A worker that stood still" below.
- **A broker paused for 120 s**, once one that did not coordinate the group and once the coordinator: no event, pair or absence was
  lost and no absence was false. The alerts waited for up to 23 s and 64 s (see [A broker that hangs](#a-broker-that-hangs)).
- **35 minutes without a fault:** 626 428 events, 382 732 alerts, none missing, false or repeated. A third worker in a group of its own
  read the same events meanwhile, with the same result.

What these runs showed as limits:

- **`rate` is too high after every stall and every takeover.** The events that waited are read in a burst ("Backlog" below).
  In each of the runs with failures, nearly all of the 40 devices that send one event a second got
  alerts of a rule for 5 a second.
- **The Kafka client can hang** when a broker dies. In the run with changes of leader, four saves did not return, and the workers replaced
  the client after 11 to 14 s. Before they did that, such a worker stood still until it was ended.
- **A broker that hangs** without dying holds up alerts longer than one that dies (see [A broker that hangs](#a-broker-that-hangs)).
- **One dead leader blocked the ingestion through the API for every partition** (2.0; changed in 2.1, see below). After each broker kill nearly
  all requests got 503 for 13 to 14 s, and for 20 s while a broker was frozen, although the other partitions had a leader: a batch
  in which nothing was confirmed stops the whole topic for 5 s. Nothing is lost if clients send again, but an event can
  then be stored twice (19 of 64 689 in this run). Producers that write to Kafka directly are not affected.
  Since 2.1 only the events for the partition without a leader wait or are refused ("Events" in
  [api.md](api.md#events)). Checked with two brokers and no replicas: with one broker paused, then killed, for
  30 s each, every request for a partition of the other broker was accepted.

**Rule changes while Kafka fails (2026-12-25).** Three brokers and three workers with a state topic; two clients changed six rules without a pause through the API.
Every alert was compared with the versions that were possible at that moment. No event, pair or absence was lost, no absence was false,
no alert came from a wrong version, no worker ended, and at the end the API, the rules topic, every worker and every saved state had the same rules:

- the leader of the rules killed for 30 s, frozen for 90 s twice, and restarted;
- the leader of the rules, then the coordinator, cut off from the other brokers for 60 s each, and one link between two brokers cut for 60 s;
- one worker cut off from all brokers, from the coordinator and from one other broker, for 40 to 60 s, and the API from the leader of the rules for 45 s.

How long old rules were used: [When a broker is cut off](#when-a-broker-is-cut-off). Events that were stored on the new
leader while the old one was cut off for 180 s waited less than a second for their alert (those of the other partitions up to 10 s), and 126 s before the consumer asked for the leader every 10 s
(`topic.metadata.refresh.interval.ms`, which `--consumer-config` changes). That was not so in a later test, where
the consumer kept the connection to the old leader during the cut: there the partition gave nothing until the cut ended.
Since then the worker connects again after 20 s
([When a broker is cut off](#when-a-broker-is-cut-off), "The events of a partition whose leader is cut off").
A worker that could not reach one broker for 4 minutes answered 503 on `/healthz` 74 s and 27 s after the cut (two runs), and 200 again 15 s after it ended.

**Repeated on 2026-12-26, before the last corrections of the health check and of the check for a recreated rules topic:**

- the same rule changes with **one broker** that was killed, frozen and restarted, also with event-time rules, and with **two of three brokers down** at once, for up to 150 s:
  nothing lost, nothing false. The API refused events for up to 172 s, and for 14 s after a plain restart of a single broker;
- **login and encryption**: `PLAIN`, `SCRAM-SHA-256` and `SCRAM-SHA-512`, with and without TLS. A wrong password, another CA or no login ends the worker with code 1;
- **the steps for several machines on Linux**, on "machines" that were containers with a Docker of their own (clocks up to 30 s apart only
  with an earlier build);
- the same rule changes with **two brokers**, one of them killed for up to 150 s, frozen and restarted: nothing lost, nothing false;
- `scripts/load_test.py` at 5 000 events/s for 90 s with a killed worker: no alert of the exactly checked rules lost;
- **45 and 40 minutes without a fault** on three brokers, with a rule change every 3 to 12 s: 551 919 events and 1 168 015 alerts, none missing,
  false or repeated, `/healthz` always 200. Threads and open files stayed constant, and so did the memory once each worker remembered its last
  100 000 alert ids.

[Permissions](#permissions) were tried with this build, on one broker.

**On three separate machines** (2026-12-26, arm64, 2.0.0): the steps of the guide, runs of minutes with killed workers, a killed broker and a cut
network, nothing lost or false. Then a run of 24 hours with 40 new orders a second, which **failed**: after some hours the workers did not keep up, and at the
end 22 percent of the alerts were still to come (none false, none repeated). The cause is corrected in 2.0.1 and was reproduced and checked on one
computer ([Capacity](#capacity)); **the run of 24 hours on the machines has not been repeated yet**.

Not covered: a full disk, a run of a day that ends well, ACLs on Kafka 4, OAuth, and client certificates. Everything
else described below is verified against the in-memory broker (`MemoryBroker`) and fake clients, which
model the parts of Kafka the worker relies on, not Kafka itself.

Risks **not** checked on purpose against a real broker:

- **`seek` in `on_assign`.** confluent-kafka rejects `Consumer.seek` inside the assignment
  callback. The adapter records the seek and installs it with `Consumer.assign`; a seek outside the
  callback that fails is retried at each poll; while a seek is pending the adapter drops that
  partition's fetched records and reports it through `seek_pending`, and the worker never accepts an
  offset gap of a partition whose seek is pending (`seek_pending_discards`). The worker's seek gap
  detection (`seek_gaps` metric) is the safety net. Whether a real consumer ever delivers a record before the seek applies is
  unverified.
- **`on_lost`.** A lost partition (session timeout, fencing) is removed from the owned set before
  the worker's revoke callback so it is never saved or committed (`checkpoint_skipped`). This was seen
  after a broker outage and after evictions.
- **`max.poll.interval.ms`.** A worker that spends longer than this between polls (a slow sink flush,
  a long snapshot, a big batch of expensive rules) is evicted from the group. The CLI catches the
  rule feed up before creating the event consumer to avoid the startup case; the steady-state case
  depends on `--poll-max`, snapshot and flush time. The eviction itself was tested with a blocked worker, not
  with work that is really that slow.
- **Eager assignor forced.** The consumer sets `partition.assignment.strategy=range` and refuses
  `cooperative-sticky`, because the worker assumes every revoke happens before any assign and that an
  assignment callback carries the full assignment. This has not been checked against broker behaviour
  during real rebalances.

**Not done (out of scope of Plan 3):**

- **Exactly-once.** Non-goal: delivery is at-least-once.
- **Repartitioning.** The worker never repartitions; see the co-partitioning limit.
- **Event-time reorder buffer.** Event-time sequences match in arrival order; `allowed_lateness_ms` only
  decides which events are dropped as late, it does not reorder (see "Out-of-order events" below).
- **MQTT and WebSocket sources.** HTTP ingestion, webhooks and the SSE alert stream are part of the
  `/v2` API ([api.md](api.md)); the worker CLI itself only reads from and writes to Kafka.

## Worker model

One process type, `Worker` (`patternstudio/runtime/worker.py`), built from five small contracts
(`contracts.py`): `Source` (polls records, seeks, commits), `RuleFeed` (rule updates), `Sink`
(matches), `SnapshotStore` and `Clock`. Implementations: in-memory (`memory.py`) for tests and
embedded use, Kafka (`kafka.py`, optional extra `kafka` = `confluent-kafka`), and snapshot stores in a
Kafka topic (`kafka_state.py`), in files and in memory (`snapshot.py`).

- **One `Engine` per assigned partition** (`PartitionRuntime`). State is isolated per
  `(topic, partition)`, so a rebalance moves state by snapshot and offset, never by key migration.
  Snapshot-per-partition is a design decision: a partition's snapshot holds its `next_offset`, its
  engine state, its rules with their versions and its watermark.
- `Worker.step()` is the single entry point: it polls the rule feed (until caught up, only that),
  polls the source, decodes and routes each record (`event_id = "<topic>:<partition>:<offset>"`,
  stream from `WorkerConfig.topics`), emits matches to the sink in engine order, advances watermarks
  and checkpoints partitions that are due. `Worker.run(stop)` loops `step` and checkpoints on stop.
- Events are UTF-8 strict-JSON objects (no `NaN`/`Infinity`, nesting at most 64 levels). The event
  timestamp is the `timestamp` field (int or float, **epoch milliseconds**) or, if absent, the
  record timestamp. An event whose `timestamp` is more than `--max-future-skew-ms` (default one hour) ahead of the
  time at which the broker stored it (of the largest such time read so far in the partition) is not processed: it is dead-lettered and counted in `future_timestamps`. One such event, from
  a device with a wrong clock or a producer that sends microseconds, would otherwise move the
  event-time watermark ahead of everybody else, and every later event would be dropped as late, also
  after a restart. An event under the limit still moves the watermark ahead by up to that much, so
  lower the limit if your producers' clocks are reliable. The first refusal of each partition is logged.
  If the topic has no append times ([below](#the-time-setting-of-the-events-topic)), the worker compares with its own clock. If that is
  more than the limit behind, every current event is refused and its offset committed, so keep it synchronised.
- The worker is single threaded. The metrics endpoint runs in a separate daemon thread but only
  serves a string the worker thread published.

## Delivery guarantees

**At-least-once. Exactly-once is not provided.** A crash never loses a match for an event whose
offset was committed; the same match may be emitted more than once.

- **Duplicates.** After a crash the worker restarts from the last saved snapshot (`next_offset`) and
  re-processes the events after it, re-emitting their matches. A duplicate is **the same match with
  the same `match_id`**, because the id derives from the rule id, the canonical partition key and the
  `event_id`s of the bound events (`<topic>:<partition>:<offset>`), never from the wall clock or the
  firing watermark.
- **Deduplication.** `DedupSink` wraps a sink and forwards each `match_id` once while it is remembered
  (an LRU of the most recent `capacity` ids, default 100 000; an id evicted from the LRU is
  forwarded again if it reappears; it is per process and not persisted). The CLI wraps the Kafka
  sink in it. **Sizing:** the capacity must exceed the number of distinct ids emitted by all owned
  partitions during the replay window: matches per record x the records between two saves of all owned partitions. Those are
  `snapshot_every_events` for each partition while the state is small, and with much state what comes in during `checkpoint_pause_ms`
  (30 s, or more: [Checkpoint order](#checkpoint-order)), so 30 000 records at 1000 events/s. A smaller LRU lets replayed duplicates through. `DedupSink` only covers in-process
  resets (a partition rebuilt after a failure); it does not cover a crash or a rebalance, where
  another process replays. Cross-process deduplication is the consumer's job, by the `match_id`
  key. Downstream consumers that need a stronger guarantee must deduplicate by `match_id`
  themselves; the Kafka alerts topic uses `match_id` as the message key.
- **Same-millisecond collision.** Ids need `event_id`; the worker always passes it. Without it (an
  embedded `Engine` call without `event_id`) distinct events of one partition in the same
  millisecond collide.
- **Processing-time match sets are not replay-deterministic** (see Watermarks): the replayed set of
  matches can differ from the original, only each match's id is stable.

### Resent events

A client that did not learn whether a batch was stored sends it again. Each copy is a record of its own, with an offset of its
own, so its matches get other `match_id`s and no dedup of alerts finds them. With an `Idempotency-Key` the API writes the
header `patternstudio-event-id: <key>/<position>` on each record
([Sending a batch again](api.md#sending-a-batch-again-idempotency-key)); a
producer that writes to the events topic itself may set it to any text that is unique per event.

- A worker drops a record whose id it saw **in the same partition** at most `--event-dedup-window-ms` (600000, 10 minutes)
  before. The time is that of the records in the log: the append time of the broker, or the time that the producer gave in a
  topic without append times, never the clock of the worker. So a worker that takes a partition over, or reads it again from a
  snapshot, decides as the first one did. A copy that was appended more than the window after the last copy of its key counts
  again. The dropped record is consumed and counted in `event_repeats_dropped`; the raw events topic still holds both copies.
  In a topic without append times the time is that of the producer, and the newest record counts: one record dated up to
  `--max-future-skew-ms` (an hour) ahead makes the worker forget every key of that partition whose last copy is more than the
  window older than that time, so a resend of those keys counts again. With append times, the default of the compose files,
  this cannot happen.
- An id is noted once the engine has processed its event: a record that went to the dead letter, or whose processing failed,
  is not seen, and a good copy after it is processed.
- **Never dropped:** a record without the header, and one whose id has an empty key or a key longer than 128 characters (the
  text before the last `/<position>`, or the whole text if there is no position): such an id is ignored, counted in
  `event_ids_invalid` and logged once. An id that a router gave a copy, `route:<topic>:<partition>:<offset>`, is ignored
  too, without a count: the copies of a router are exact already ([The router](#the-router)).
- The seen ids are in the partition state (`event_seen` of the engine part of the snapshot), kept per key as ranges of
  positions, so a batch is one entry. They are saved with the partition and survive a crash, a rebalance and a takeover. A
  snapshot of 2.x has none: the ids of the events before the upgrade are not known.
- **Bound.** The partitions of one worker keep at most `--event-dedup-max-keys` (200000) different keys together: a batch whose
  events went to several partitions is held in each of them and counts once. Past the bound the key whose last copy was read
  longest ago is forgotten in all of them, and a resend of it counts again: `event_dedup_keys_shed` counts them, the first one
  is a `WARNING` in the log, and `/healthz` gives the warning `event_dedup_shedding` ([Is a worker healthy?](#is-a-worker-healthy)).
  In spike V8 (20 000 events/s, a full window, 12 partitions) the seen state of the largest partition was at most 3.9 MB of
  JSON, far below `--max-snapshot-bytes`; batches of fewer than about 60 events at that rate fill the bound.
  The bound counts keys, not positions: a producer that gives one key to many events with positions that are not
  consecutive makes a range for each, without a bound (one key with 100 000 such positions took 1.7 MB of JSON). Give each
  batch its own key, as the API does.
- A worker of 2.x ignores the header and matches both copies.

## Checkpoint order

For each partition: **flush the sink, then save the snapshot, then commit the offset.**
`sink.flush()` (if the sink has one), `store.save(snapshot)` (which holds `next_offset`), then
`source.commit({tp: next_offset})` with the runtime's `next_offset`, never the source position.
Triggers: `snapshot_every_events` records (default 1000), `snapshot_every_ms` of clock time (default
5000) with unsaved work, revoke, `stop`. A snapshot holds the whole state of the partition, so with much state a save takes long. The
first two triggers then wait (`checkpoint_pause_ms`): from one save of a partition to the next pass at least 10 times what the last save of each
partition of the worker took together, but not more than 30 s, or twice what they took if that is longer. What counts is the processor time to make and
write the snapshots; waiting for a broker does not. So saving takes about a tenth of the time until all partitions together need 3 s, then more, and
never more than about half of the processor time. The longer pause has a price: after a crash or a failed flush more events are replayed, and in processing time **a replay
can alert falsely** ([Watermarks](#watermarks-and-timers), "Replay"). If the flush or the save fails the checkpoint is abandoned
(`checkpoint_failures`), nothing is committed and it is retried at the next trigger; a failed flush
also resets every partition processed since its last good checkpoint so their matches are replayed. A
failed commit is counted (`commit_failures`); the saved snapshot remains the restore point. On
assignment the store is the authority: the partition resumes from the snapshot's `next_offset` even
if the committed offset is ahead.

A worker that stood still checks that it still owns its partitions before it saves (see
[A worker that stood still](#a-worker-that-stood-still)). One that lost a partition without standing still (a
network partition) cannot save it if the state is in a topic: the broker refuses. In a state directory it
may save that partition's snapshot once before it learns of the loss; the next owner that restores then gets a
slightly older or newer state and replays from its `next_offset`, which stays within at-least-once
(duplicates, no loss).

## Rebalance (eager)

Rebalancing is eager: on a join, leave or loss, every member's partitions are revoked first and then
a new assignment is delivered. On **revoke** the partition is checkpointed (flush, save, commit) and
its runtime dropped. On **assign** the runtime is restored from the partition's snapshot (rules
included, then reconciled with the rule feed), or started fresh at the committed offset; open runs and
pending deadlines survive and fire once. Partition ownership lost without a callback (`on_lost`) is never
saved or committed.

The engine part of a snapshot has version 2 since 3.0. A worker of 3.0 reads the version 1 of 2.0 and 2.1 and
continues it: the window entries of values that were no number are dropped (a session keeps them as activity), and
the rules are upgraded to format 3. It writes only version 2, which 2.x cannot read: do not go back to workers of 2.x
once a worker of 3.0 saved a partition. Tests: `tests/unit/engine/test_snapshot_v2.py`, with the snapshots
of `tests/fixtures/v2_1/snapshots` written by 2.1.0.

## Where the state lives

The new owner of a partition needs the snapshot of the previous one. Choose one place for all workers of a
group:

| | `--state-topic NAME` | `--state-dir DIR` |
|---|---|---|
| Snapshots are in | a compacted Kafka topic | files |
| Workers may run | on any machine that reaches Kafka | where they share that directory |
| A worker that lost its partitions | cannot overwrite the new owner's state | might, once (see above) |
| One save costs | a Kafka transaction: 21 ms (median) in the test stack | a file write |

With separate directories a partition that moves restarts from the committed offset **without its open sequences
and windows**, or from an old file. Changing from one place to the other has the same effect once: the
new place is empty.

### The state topic

Create it before the first worker starts; a worker that does not find it exits with code 1 after 60 s. The
compose file uses (one broker):

```
kafka-topics.sh --bootstrap-server HOST:PORT --create --topic patternstudio.state --partitions 6 --replication-factor 1 \
  --config cleanup.policy=compact --config segment.ms=600000 --config segment.bytes=67108864 --config min.cleanable.dirty.ratio=0.1
```

- **`cleanup.policy=compact` is required.** With `delete`, the default of Kafka, the state of a quiet partition
  disappears after the retention time. A worker checks this when it starts and exits with code 1 if Kafka may delete
  snapshots. If it is not allowed to read the settings of the topic, it only logs a warning.
- **Transactions must work.** When a worker starts it writes a test record (key `["check", GROUP]`, no value) in a transaction,
  commits it and reads it back. If that does not succeed for 60 s it exits with code 1, and says which permission is missing if that is the reason.
  Each broker has `transaction.state.log.replication.factor=3` and `transaction.state.log.min.isr=2` by default: with
  fewer than 3 brokers set both to 1, as the compose file does.
- **Replication.** With several brokers use 3, with `min.insync.replicas=2`, as for the other topics. A lost
  state topic loses the open sequences and windows, not the events.
- **Two brokers that are also the controllers** survive a failure no better than one: neither can decide without the other, so everything
  stands still until both are back (nothing is lost). With a controller on a third machine, one of the two brokers can fail.
- **Partitions.** Any number works; about as many as the events topic has keeps the search short. Adding some later is
  useless, not dangerous: every record tells how many partitions there were at the first save, the workers go on
  using those, and the log says so. To use more, stop every worker and make a new topic; the state starts from zero.
- **Size.** Each save writes the whole state of a partition, compressed, and by default a busy partition is
  saved every 1000 events or 5 s, with much state less often ([Checkpoint order](#checkpoint-order)). The segment settings make Kafka clean up soon. Watch
  `state_saved_bytes`; if it is too much, raise `--snapshot-every-events` and `--snapshot-every-ms`, which
  makes the replay after a crash longer.
- **Message size.** Snapshots are cut into parts of 500 000 bytes, so the default limit of the brokers is enough.
- **Largest snapshot.** In a state topic a snapshot may unpack to at most 256 MiB (`--max-snapshot-bytes`). A larger
  one is not saved, nor packed (the checkpoint fails and commits nothing, `state_save_failures`); give the worker
  more memory and raise the option. A record that unpacks to more, for instance one
  written to the topic to fill the worker's memory, is refused while it is unpacked and counts as corrupt.
- Several groups can share one topic: the group is part of the key.
- **ACLs**, if the cluster has them: see [Permissions](#permissions). Brokers must be 2.5 or newer.

How a save works: the parts and the committed offset are **one transaction**, bound to the membership that the
worker had when it got its partitions. So a snapshot is there completely or not at all, and never without its
offset; the broker refuses the transaction of a worker that the group has replaced, even if that worker does not
know it yet. A new owner reads the topic backwards from its end until it finds the snapshot, so a
recent one is found at once.

If a worker dies in the middle of a save, the broker first has to end the open transaction. Partitions whose
snapshots are in the same partition of the state topic can only be restored after that: 15 s for the transaction, and up to 10 s until
the broker looks. The worker asks once a second, and its other partitions go on meanwhile: with 12 partitions, half of them
behind an open transaction, the others alerted after 2.2 s and those after 17.3 s. Events wait, nothing is lost,
and the time does not count against `within_ms`. `assign_failures` grows and the log says `unfinished save`.

The save commits the offset, so the worker does not commit it again. It still commits through its consumer when it checks, after
a pause, that it owns its partitions. From then on the broker logs a warning for each save, `has received offset commits from consumers as
well as transactional producers`. It is harmless: both ways commit only what the state topic holds.

## Rule hot deploy (compacted rules topic)

Rules live in a compacted topic (default `patternstudio.rules`) with **exactly one partition**: a worker refuses any
other number and exits with code 1. Key =
`rule_id`, value = rule JSON (a document of format 3, `ir_version` 3, or of format 2, which the worker upgrades to 3
when it reads it; a worker skips any other format, a document without `ir_version` and a rule of 1.x included); an empty value is a delete tombstone.
`kind` is required on every pattern node and predicate of a rule document (`"kind": "event"`, `"kind": "cmp"`, ...): a rule without it is rejected. Every worker reads the topic from the beginning
and applies upserts and deletes in order, so an update takes effect for the next event on every
partition. **No event is processed before the rule feed has caught up**; when it has, the rule set is
authoritative and rules restored from a snapshot that the feed does not know ("zombie" rules whose
tombstone was compacted away) are removed (`rules_reconciled`). If the previous owner of a partition had read more rule changes
than this worker has, the partition waits until this worker has read them too. This reconcile only happens when the
feed says its rule set is authoritative (`RuleFeed.authoritative()`, default true); a feed whose
topic is missing is not, so restored rules are kept (`rules_reconcile_skipped`, logged). Invalid messages are skipped (the
previous version of the rule stays active), logged as `rule record invalid: rule=<id> offset=<n> reason=<reason>` and
counted in `patternstudio_rule_records_invalid_total{reason}`. The reasons: `signature` (with `--rules-public-key`: no valid signature of the API, a
tombstone included; old unsigned records still in the topic are counted again at each start until compaction removes them;
[Signed rules](high-availability.md#signed-rules)), `no_ir_version` (the key is missing), `unknown_rule_format` (an
`ir_version` other than 2 or 3, `null` included), `not_json`, `invalid_literal` and `regex_unsupported` (the checks of 3.0, a rule of 2.1
that compares a text with `>` for example), `invalid_rule` (anything else, a key that is not the rule's `id` included).
A rejected update is counted
(`rule_rejected`, see `Worker.rejected_rules()`).

**Version = the message offset** in the rules topic. A partition ignores an update older than the
version it has applied for that rule id, which makes replay idempotent. An update with a newer
version but **identical content** (a re-publish of the same rule, also the same rule of format 2 written again as
3, as the first API of 3.0 does: the content is compared after the upgrade, not as bytes) only bumps the version and
keeps the rule's open windows and sequences; changed content, or a delete followed by a re-add, resets the rule's state.
Deleted rule ids keep their version entry in the partition (and its snapshot) so a stale replay
cannot resurrect them; this table grows by one small entry per distinct rule id ever deleted. Consequently **after
recreating (or moving) the rules topic, whose offsets restart at 0, stop every worker, clear the
state (delete the files, or delete the state topic and create it again), and restart**. Workers that find a recreated topic stop with
exit code 1 and `was deleted and created again`, also when they start with a state that is older than the topic; they do not go on with
rules that the topic no longer holds. They cannot tell if the new topic has already grown past the old one and holds a newer
message for each rule of the state; then the new rules apply. **Do not add partitions to the rules topic.** A rule would move to another partition, where its versions start again. A
worker looks once a minute and exits with code 1, and it does not start again: make
a new topic with one partition, and clear the state as above. **The rules topic must be compacted**: with `cleanup.policy=delete` rules disappear after the
retention time, so a worker that finds this exits with code 1. **If the rules
topic does not exist** the feed is never caught up, so no event is processed; after 60 s
(`fail_after_s`) it raises and the CLI exits 1. A misspelt `--rules-topic` therefore exits non-zero
instead of running with an empty rule set.

**What a change does to alerts.** A rule that did not change keeps its open sequences and windows, and
neither loses nor repeats an alert. Of the rule that did change:

| Change | Its open sequences, windows and cooldowns |
|---|---|
| the same rule published again | stay |
| any difference, also in the name or the description | start from zero |
| disable, delete | are lost; no alert comes from them |
| enable | start from zero |

So an absence that was waiting does not alert if its rule is edited meanwhile. Events that wait in Kafka
when the change arrives are matched with the new rule. Each worker changes at its own moment, some tenths of a
second apart.

**Time until every worker has a change**, measured with `tests/integration/test_hot_deploy.py` (three workers,
one broker, one laptop, about 350 events/s, 15 changes through the API): the API answered after 15 to 32 ms, and
all three workers had the change 0.08 to 0.20 s after that.

**Has every worker got it?** `deployed` in the API means that Kafka has the change. The API and the console do
not know the workers, so they cannot tell more. The metrics can: compare `patternstudio_rules_position` of the
API (`GET /v2/metrics`) with `patternstudio_rule_feed_position` of each worker. A worker with the same number
or a higher one has read the change; `rules_rejected` above 0 means that it refused a rule, and its log says why.
The worker's number is as old as its
last `--metrics-interval-ms` (5 s).

### When a broker is cut off

A worker reads the rules from one broker, the leader of their topic. If that broker is cut off from the others, they choose a new
leader, but the old one does not know it. It goes on answering that there is nothing new, and a Kafka client that is
connected to it believes that: it asks only brokers that it is connected to who the leader is. A shorter
`topic.metadata.refresh.interval.ms` does not help here, because the client asks the same broker. (The worker sets it to 10 s for the consumer of the events,
which is usually connected to several brokers. That helped in one test, but not in a later one where that consumer
kept its connection to the old leader: see "The events of a partition whose leader is cut off" below.) In a test of seven minutes the workers
used the old rules all the time, without any error.

So each worker asks up to five brokers, every 5 s and over new connections, how far the rules topic reaches for a
`read_committed` reader: the last stable offset, which leaves out a transaction that has not ended yet. No reader gets the
records of such a transaction, so it is no change that is missing, however long it stays open (3.0; before, one of 30 s made the
worker unhealthy). If any of them has more than the worker has read for 2 s, the worker reads on from that broker. The log says
`rule changes are late`, and `rule_feed_reconnects` grows. The readers of the config topic in the API (and of the rules topic,
and the routes in the worker) ask in the same way.

If no majority of these brokers can say how far the topic reaches, the worker cannot know whether it has every change. After
30 s without a confirmation that it has them all, for this reason or because changes are missing, it is
[not healthy](#is-a-worker-healthy). It goes on with the rules
that it has. It never starts with old rules in silence: at the start it waits up to 30 s for the answer of the majority, then it logs an error.

Tried with three brokers and three workers. The columns say for how long after the API confirmed a change a worker still used
the old version, before and after this check was built in:

| Fault | Before | Now |
|---|---:|---:|
| Leader of the rules cut off from the other brokers for 7 minutes, a change every 30 s | the whole time | about 7 s for the first change; every later one was there when looked at, 3 s after it |
| The same and two more cuts, 60 s each, with changes all the time | 43 s | 9, 9 and 21 s in three runs |
| Leader of the rules frozen for 90 s, twice; killed and restarted | 49 s | 3 s and less than 1 s in two runs |

The figures are the longest delay of each run, not limits.

**What remains: one worker that cannot reach the leader of the rules**, while the others can. No other broker may give it the
rules, so it uses the old ones for the partitions that it still can read: up to 57 s in one of two runs with a cut of 60 s. `/healthz` answers
503 after 30 s and the log has the error, and about 5 s after the cut the worker had every change. End such a worker if
old rules do more harm than a missing worker; its partitions go to the others.

**The events of a partition whose leader is cut off.** The consumer of the events can stay with the old
leader as well. In `tests/integration/test_ha_faults.py` the leader of the rules, which also led a partition of `patternstudio.events`,
was cut off from the other brokers for 90 s. They chose a new leader after about 15 s, but in three of four runs that partition
gave no alerts until the cut ended, about 75 s later: the worker that read it read nothing of it, and `/healthz` answered 503
`events: no progress` after 61 and 62 s. The 10 s refresh of the leader did not help, most likely because the consumer asked the
old leader, which still named itself.

So the worker compares, at each look of the brokers (every 5 s), the end of each partition with the end that its consumer got
with its last fetch. If another broker has had more for 20 s, and the worker read nothing of that partition meanwhile, it reads
on through a new consumer that starts at that broker. The log says `events: no progress: ... connecting again through`, and
`source_reconnects` grows. 20 s is what the consumer needs to find a new leader by itself: the next refresh of the leader (10 s)
plus a fetch that hangs (`socket.timeout.ms`, 10 s). The worker gives up its partitions as in a rebalance: it saves their state
and commits their offsets through the old consumer, if the brokers still take them, and the group gives them out again, so no event
is lost; what was read after the last saved state is read again, as after any rebalance, and its alerts have the same
`match_id`s. A partition that is quiet (the consumer knows its end), one that reads slowly, one that waits for a retry, and one whose
leader does not answer at all (no broker knows better) do not count, nor a worker that hangs. An open transaction does not count
either, on an events topic or a routed one: the consumer reads `read_committed` (the default), so the worker asks the brokers for
the ends that such a reader gets (the last stable offsets), for this and for its health; with
`--consumer-config isolation.level=read_uncommitted` it takes the high watermarks. Nor does a
worker that no longer owns any partition connect again: that would cost the group a rebalance and help nothing. A reconnect that
does not help is tried again after 30 s, then after 60 s, and so on up to 5 minutes; once a reconnect has helped for 5 minutes,
the next one waits 30 s again.

Measured in the cut cases of that test (cuts of 60 and 90 s; the cut broker was out of every ISR after about 16 s). Without the
reconnect, a partition that stayed with the old leader alerted again only after the cut ended, 62, 64, 93 and 94 s after it (four
runs). With it, the partition alerted 46 and 48 s after the cut, 2 to 6 s after the worker connected again (two runs). In
the other runs the group gave the partition to another worker by itself after 28 to 36 s, most likely because the coordinator of
the group was on the cut off broker as well. The case of the leader of the rules now requires the alert within 70 s: the new
leader (up to 25 s), one look (5 s), the 20 s, the rebalance (session timeout of the workers, 10 s) and 10 s for the rest.

What remains. Seen in the test: a worker whose thread waited 15 s for each of several commits, while the group was already
moving its partition, read nothing meanwhile and connected again too (three runs); that costs one more rebalance, nothing else.
(Since then a worker whose partitions were all taken away before it connects again does not.)
The producer of the alerts can also stay with a cut off leader of a partition of `patternstudio.alerts` (once: 86 alerts not
confirmed within 10 s); the worker then writes those alerts again, and they came in time. Not tested: a worker that stays in the
group as a cut off coordinator knows it, while its new consumer joins the group as the other brokers know it, would read some
partitions together with another worker for a while. A save carries the member and the generation of its group, and the brokers
refuse it once the group has moved on ([The state topic](#the-state-topic)), so the state should not be mixed up, but alerts can
be written twice (with the same `match_id`).

## Semantics

These rules hold for every rule, in the engine as a library, in the embedded API and in the workers. The tests named
below pin them.

### Each start of a sequence has its own `within`

Every event that matches the first step starts a run of its own, and `within` counts from that event. So a later start
can still complete when an earlier run has expired. Steps `action == A`, `action == B`, `within` 10 s, events
`A@0 s, A@8 s, B@11 s`: one match at 11 s (`A@8 s -> B@11 s`). `within` applies to every run, also one that starts at
timestamp 0. Tests: `test_start_ts_per_run`, `test_a_run_from_time_zero_expires_like_any_other` and
`test_sequence_equals_the_model` in `tests/unit/engine/test_sequence.py`.

### Give every child of an `all_of` an alias

The events of an alert are named by the aliases of the steps that bound them. Two children of an `all_of` without an alias
both bind under `_`, so the later one replaces the earlier: the alert holds the id of one of the two events in `event_ids`,
and its `match_id` derives from that one. Matching is not affected. With an alias for each child (`login`, `pay`) the
alert names both.

### Windows count finite numbers only

A window records the field of an event only if it holds a JSON number (not a boolean) that is finite as a
floating-point number. Any other value, the text `"75"` included, is treated as a missing field: it feeds no
aggregate, `rate` included, and in a session it only keeps the session open. This keeps the state of a window safe to
write as JSON, and an aggregate cannot become `nan`. Sliding `count >= 2` over 60 s, events `10@0 s, "nan"@1 s,
"inf"@2 s`: no match (the count is 1). `rate` is the number of values divided by the time between the first and the
last of them: in 2.1 a value that was no number still counted for that time. Sliding `rate` over 100 s, events
`"x"@0 s, 1@2 s, 1@4 s`: 1.0 per second (2.1: 0.5). Tests: `test_non_finite_values_are_not_counted` and
`test_rate_spans_the_numeric_entries_only` in `tests/unit/engine/test_window.py`, `tests/unit/engine/test_snapshot_v2.py`.

After an upgrade from 2.1, a window keeps what 2.1 stored. 2.1 stored a text such as `"75"` as the number 75, so
such values, restored from a 2.1 snapshot, keep counting until they leave the window; only new events are read
without conversion. The state of a key is not larger than in 2.1 for sliding and tumbling windows, and smaller when
values are no numbers (2.1 kept `[ts, null]` for them). In a session such a value is an activity mark
`[ts, null, 1]`, one item more than the `[ts, null]` of 2.1, and a mark is dropped once it holds no two parts of a
session together, so a session can be at most 2 bytes per mark larger than in 2.1.

### Tumbling and session windows alert once, when they close

A window has `emit`: `"on_close"` or `"every_event"`. A new tumbling or session window gets `on_close`: it gives at most
one alert, when it closes, and only if its final value meets the condition. The alert has `ts_ms` = the end of the
window (tumbling: start of the bucket + `size_ms`; session: last event + `gap_ms`), and binds the last event of the
window, so its `match_id` is that of one window. Tumbling 60 s, `avg > 50`, events `80@1 s, 70@2 s, 30@3 s, 0@4 s,
20@5 s`: no alert (the average is 40 at the end); `every_event` alerts at 1 s, 2 s and 3 s. A sliding window has only
`every_event`, and `on_close` on it is refused. Rules of format 2 are upgraded with `every_event`, so they keep the
alerts of 2.1.

The close is a deadline that can alert, like an absence. In processing time the watermark fires it when it reaches the
end; an event exactly at the end of a session still joins it. In broker time a quiet partition gets a time marker for it
(see Broker time), and the embedded server fires it on its watermark tick. In event time it fires when the watermark
reaches end + `allowed_lateness_ms`; later events of the window are late and counted in `late_dropped`. An open window
is kept until it closes, also by `--state-ttl-ms`, and a snapshot lists the open windows in `closes`. In processing time
an event that the clock puts into a window that has already closed (the clock was set back) opens it again, empty of
what it held before its close; it closes once the clock has passed the watermark again. A step back delays the close
alert of a window that is open by the size of the step, because the window ends at a time of the clock: with a bucket
that ends at 10 s, a clock set back from 5 s to 0 s gives the alert when it shows 10 s again, 5 s later than without the
step (the watermark stays at 5 s meanwhile, so nothing closes early or twice). In
event time, a partition that delivers no events closes its windows once `--idle-timeout-ms` moves its watermark.
Tests: `tests/unit/engine/test_window_close.py`, `test_a_closed_bucket_opened_again_by_a_step_back_starts_empty` in
`tests/unit/engine/test_window.py`, `test_a_step_back_delays_a_close_by_its_size` and
`test_an_idle_event_time_partition_closes_its_window` in `tests/unit/runtime/test_watermarks.py`,
`test_quiet_partition_requests_a_marker_for_the_close` in `tests/unit/runtime/test_markers.py`, and
`test_close_on_a_quiet_partition_fires_within_marker_latency` in `tests/integration/test_kafka_time.py`.

### A tumbling window keeps the recent buckets

A tumbling window of a rule in processing time that alerts at every event keeps the buckets from the older to the newer of the last two events.
An event of any other bucket opens a fresh one, so the state of a key does not grow without bound; only events out of
order are affected. A rule in event time keeps every bucket that an event accepted by its `allowed_lateness_ms` can still
fall in. Tumbling 10 s, `sum >= 10`, events `5@0 s, 1@25 s, 1@26 s, 5@3 s`: no match (bucket 0 does not hold 5 + 5).
Test: `test_a_tumbling_window_forgets_older_buckets` in `tests/unit/engine/test_window.py`.

### Sliding and session windows place an event by its timestamp

An event is evaluated against its own window: the entries of the last `size_ms` before its timestamp, or the session
that its timestamp belongs to. An event far older than the others is not evaluated together with them. Sliding 10 s,
`count >= 2`, events `5@100 s, 5@0 s`: no match. Events in order are not affected. Test:
`test_an_event_older_than_the_window_is_left_out` in `tests/unit/engine/test_window.py`.

### `between` needs two ordered numbers

The value of `between` must be a list of two numbers, the low bound first, or a `ref` to a field of an earlier event;
any other value refuses the rule (`'between' in ... needs a list of two numbers`, `... needs the low bound first`).
Text is not a number, so `["1", "5"]` is refused. A condition that can never hold, and that always holds under `not`,
is a mistake that the author should hear about. Tests: `test_unusable_comparison_values_are_refused` and
`test_usable_comparison_values_are_accepted` in `tests/unit/ir/test_validate_conditions.py`.

### An invalid regular expression is refused

Regular expressions run on RE2. A rule with a pattern that RE2 refuses (invalid, a backreference, a
lookaround, a possessive repeat, an atomic group, or more than 1 MiB in RE2) is refused as `regex_unsupported`: the API
answers 422, a worker rejects the rule, and the engine raises `RuleValidationError` if such a condition reaches it
anyway. As a condition that is always false, it would also match every event under `not`. Tests:
`tests/unit/engine/test_re2.py` and `test_the_engine_refuses_a_rule_with_an_invalid_regex` in
`tests/unit/engine/test_predicates_compiled.py`.

### No comparison converts a type

Since 3.0 a value is compared only with a value of its own JSON type. This also holds for a comparison with an earlier
event (`ref`).

- `>`, `>=`, `<`, `<=` and `between` match numbers only. The text `"75"` is not a number, and neither is `true`: the
  event `{"temp": "75"}` does not match `temp > 50`. In 2.1 it did.
- `==` and `!=` never cross types: `true` is not `1`, `"75"` is not `75`. `!=` holds whenever `==` does not, so
  `"75" != 75` holds. A field that is `null` counts as missing, and a condition on a missing field never holds:
  `x == null` matches no event, and `x != null` matches the events where `x` is there and not `null` (use `exists`
  for that). Inside a list or an object `null` equals `null`: `[null] == [null]`. Two texts are equal if they are
  the same text, two integers if they are the same number, and other numbers if they differ by less than 1e-9
  (`1 == 1.0`). A floating-point number holds about 16 digits, so a comparison as floats would make the ids
  `1234567890123456789` and `1234567890123456790` equal, and a sequence could join the events of two customers.
  Lists and objects are equal when their items are, under the same rule.
- `contains`, `starts_with`, `ends_with`, `regex` and `in` with a text read texts only: the number 175 does not
  contain `"7"`. `in` with a list holds when the value equals one of its items: `1` is not in `["1", "2"]`.
- A literal that can never match is refused with 422 `invalid_literal`, because under a `not` the condition would
  hold for every event: `contains`, `starts_with`, `ends_with` and `regex` need a text, `in` a list or a text. A
  window compares a number, so its `op` is one of `>`, `>=`, `<`, `<=`, `==`, `!=` and `between`, and its `value`
  a number. 2.1 matched these through text conversion; 3.0 does not convert, so the rule is refused instead of
  silently never matching. A stored 2.x rule with such a literal is a broken version after the upgrade (kept,
  listed, not deployed). Tests: the "literals that can never match" section of `tests/unit/ir/test_format_3.py`,
  `test_upgrade_refuses_a_2_rule_that_matched_only_by_conversion` in `tests/unit/ir/test_upgrade.py`.

The values of `partition_by` are the exception, as in 2.1: `true`, `1` and `1.0` in a key field make one key, and a list
`[1]` the key of the text `"[1]"`.

There is no setting that converts fields, not even for a stream whose producer sends numbers as text: that producer
must send numbers. A dry-run lists in `type_mismatches` the fields of the events whose type differs from what a
condition compares ([API](api.md#dry-run)), and the test page of the console shows them. Tests:
`tests/unit/engine/test_no_coercion.py`, `tests/unit/engine/test_predicates.py`.

## Watermarks and timers

`WorkerConfig.watermark` is a policy prototype (a private deep copy per owned partition); after each
step (event time: after each record) a result greater than the partition's last watermark goes to `engine.on_watermark`, where
deadlines (absence, `within`) fire and state TTL eviction runs. It never moves backwards.

- **Processing time** (`ProcessingTimeWatermark`, the **default**). If the events topic has append times, they are the time of
  everything, and [the next section](#the-time-setting-of-the-events-topic) replaces the points below. Without them (`CreateTime`, the default of Kafka)
  a worker does what 2.0 did: the watermark is the worker clock, at most once per `tick_ms` (1000). In detail:
  - *One clock.* Processing-time rules that keep state (sequences, windows, composites, cooldowns) take
    the time of an event from the worker's clock, read for each event when it is processed. Their
    deadlines use the same clock. The event's `timestamp` and the Kafka record timestamp do not matter, so
    producers with wrong clocks cannot disturb them. A single-event rule without a cooldown reports the
    event's `timestamp`.
  - *Backlog.* Events that waited in Kafka count as happening when the worker reads them: a backlog is a
    burst. Three failed logins spread over a day and read together look like three in one second, and
    `rate` (the number of events divided by the time between the first and the last one) is far too high.
    If a worker lags by more than `within_ms`, an absence can alert although the event that cancels it is
    in the topic. If results must follow the source, or be the same in a replay, use event time.
  - *Downtime does not count against `within_ms`.* A snapshot holds the time it was taken at. After a
    restart or a rebalance the open sequences and the remembered parts of an `all_of` are moved by the
    time the partition had no worker, so an `A -> B` still completes, and an "order without payment"
    does not alert if the payment waits in the topic. An absence that nothing cancels alerts when the
    rest of its time has passed after the restart, so later by the downtime. A payment that came too
    late, but while the worker was down, still cancels the alert. Windows and cooldowns are not moved.
  - *Replay.* After a crash or a failed flush the worker reads the events since the last save again, and they too count as happening then: what came
    in over the whole time since that save becomes a burst. A window, or an `A -> B`, whose length is **shorter than the time since the last save, downtime included,** can then
    alert although the events were too far apart, and with a `match_id` of its own, so nobody can sort it out as repeated. That time is 5 s
    with little state, and with much state up to `checkpoint_pause_ms`: 30 s, or more if saving everything takes over 15 s. In a test with two rules of
    10 s, whose events always came 15 s apart, a crash gave 15 false alerts with a save every 5 s, and 25 with one every 15 s. A clean stop
    saves first, so it does not cause this. With `--event-time` no rule is affected.
  - *Hosts whose clocks disagree.* If a partition moves to a host whose clock is behind, or the clock is set
    back while the worker is down, the open sequences move back by the difference and keep the time they had
    left. Alerts are not lost, but absence alerts wait until the clock passes the time that the
    partition had already reached. If the clock is ahead, the difference counts as downtime.
  - *When the downtime ends.* A restored partition starts its timers when its first record arrives, or
    when a poll returns fewer than `--poll-max` records, so nothing else was waiting. If the
    worker does not catch up, they start after as long again as the downtime. A consumer returns nothing until
    its first fetch arrives, so a partition whose log holds unread records, or whose log end is unknown,
    waits up to 10 s for its first record. From then on the events that cancel a run must be read within the rest of its `within_ms`.
  - *After a crash* the time since the last snapshot counts as downtime too. A partition with new events
    is saved every 5 s (`snapshot_every_ms`), or with much state after `checkpoint_pause_ms` if that is longer. One without, but with pending deadlines, is saved after 5 s, then
    after 10 s, 20 s and so on, up to once a minute. So its absence alerts can come up to a minute later.
  - *When the clock steps back* in a running worker (a correction), windows, `all_of` and cooldowns continue with the new
    time: a window starts to fill again and a cooldown lasts at most its own length from there. A sequence
    ignores an event that is older than the last one it bound, so an `A` from before a correction is not
    completed or cancelled by a `B` after it, and the watermark never goes back, so absence alerts wait
    until the clock passes the time it had before the correction.
  - *Limits.* In these cases an absence can still be wrong or missing:
    - *The first record takes more than 10 s after a restart.* The timers start without it. A run with less
      time left than the fetch still needs then alerts, although its cancelling event is in the topic.
      If the broker did not tell the log end at the restore, a real absence waits those 10 s too.
    - *A worker that keeps crashing.* Each restart continues from the last save, so the end of every life is
      lost and absences alert later: up to about three times `within_ms`, plus the downtime. If no life
      lasts longer than the time to the next save (5 s, or `checkpoint_pause_ms`), or than the first fetch above, the timers never advance
      and absences **never alert** until the crashes stop. A clean stop saves, so it does not count.
    - *A pause of less than 5 s* counts against `within_ms`; a longer one does not (see
      [A worker that stood still](#a-worker-that-stood-still)).
  - *Snapshots of older releases* do not hold their time. The downtime then counts against `within_ms`
    once, and the worker logs it. An older release refuses a snapshot with the new field as corrupt.

  **This policy is unsafe for event-time rules**
  (`time_semantics="event"`): such rules drop as late every event older than the clock minus
  `allowed_lateness_ms`, and their deadlines fire by wall clock; the worker warns and counts
  `semantics_mismatch` once per such rule. Its **match sets are not replay-deterministic**: they
  depend on when the worker read the events (ids of a given match stay stable).
- **Event time** (`EventTimeWatermark`, CLI `--event-time`): watermark = greatest event timestamp seen
  in the partition minus `--max-out-of-orderness-ms` minus 1; it moves only when events arrive. All
  rules then run on event timestamps, those in processing time too. Use it
  for event-time rules and when replays must reproduce the same matches. **The matches of event-time
  rules depend only on the order of the records in the partition**: not on `--poll-max`, nor on crashes
  and restarts, also when events arrive out of order. This does not cover: `--idle-timeout-ms` (it
  reads the clock), events near the `--max-future-skew-ms` limit, a rule deployed while events flow (it
  applies from whatever record comes next), and a restart without the partition's snapshot. With
  `--state-ttl-ms`, idle state is evicted up to a tenth of the TTL late. `--idle-timeout-ms` lets an
  idle partition's watermark follow the clock, but **it is hazardous for backfill or lag**: a lagging
  partition can look idle, its watermark jumps to "now" and the queued old events are dropped as
  late. Leave it unset for backfills and whenever lag can exceed the timeout.
- **Out-of-order events.** There is no reorder buffer. An event is accepted unless it is older than the
  watermark minus the rule's `allowed_lateness_ms`. What an accepted late event does:
  - *Windows* place it by its timestamp and evaluate the window it belongs to. Sliding windows that end
    at events already processed are not evaluated again: if the late event was the one missing for a
    match there, that match is not emitted.
  - *Sequences* bind in arrival order. A late event can complete or cancel a run that started before it, but a
    `B` that arrives before its `A` is missed. With the default `skip: "skip_past_last"` a match also
    ends every run that started before the match's last event, so a late `B` for one of those is missed:
    `A@0, A@11, B@12`, then a late `B@5`, gives one match, and two with `skip_to_next` or `no_skip`.
  - *`all_of`* remembers the latest match of each branch, so a late event may find that its partner was
    replaced.

### The time setting of the events topic

Kafka stores one time with each record. With `message.timestamp.type=LogAppendTime` it is the time at which the broker
stored the event, and a worker without `--event-time` uses it for all rules that keep state. The clock of the worker then changes no
result: the same log gives the same alerts after a pause, a restart, or a move to another worker. With
`CreateTime`, the default of Kafka, the time is that of the producer, whose clock may be wrong, so the worker uses its own clock
as described above.

`docker-compose.runtime.yml` creates `patternstudio.events` with `LogAppendTime`, and does not change a topic that exists. A
worker reads the setting when it starts and warns if it is `CreateTime`. To change it, **after every worker is 2.1**:

```
kafka-configs.sh --bootstrap-server HOST:PORT --alter --entity-type topics --entity-name patternstudio.events --add-config message.timestamp.type=LogAppendTime
```

Each partition changes over with its first new record, and stays so. There is no way back to 2.0 after that without losing the open
sequences and windows, because 2.0 does not read the state that is saved from then on.

| Construct | With append times | Difference from the clock of the worker |
|---|---|---|
| Windows (tumbling, sliding, session) | Limits and contents by append time | After a pause, events count in the windows in which they were stored, not all in the current one |
| `rate` | Count divided by the time between the first and the last event | Right after a pause or a move, too. See the first limit below |
| Sequences, `within_ms`, `all_of` | Append times only | The time without a worker counts. With a limit of 10 minutes, a payment stored 20 minutes after its order no longer cancels the absence, also if the worker was down for 15 of them |
| Absences | Alert when the time of the partition passes the limit | Not postponed by downtime. After an outage, all that are due alert at once, with the time at which they were due |
| Cooldowns | Counted in append time | More alerts after a pause: a backlog of an hour is no longer read within one cooldown |
| State TTL | Counted in the time of the partition | A partition without events keeps its keys until its next record. Its state cannot grow meanwhile |
| A rule without state (one event, no cooldown) | The alert has the event's own `timestamp`, if there is one | None. The field says when the thing happened, and nothing else depends on it |
| Other alerts: `ts_ms` | Append time of the last event, or the time at which the absence was due | Can be long before the alert is sent, which is in `emitted_at_ms` (clock of the worker) |
| `--max-future-skew-ms` | The event's own `timestamp` is compared with the largest append time read so far in the partition | Does not depend on when the event is read. With `--event-time` that time is not saved: a worker that takes the partition over starts with the next record |

With `--event-time` only the last row applies, and an event without a `timestamp` gets the append time.

**Limits**

- **One append time per batch.** Events that a producer sends together get the same time. A window with a single batch has a length of 0, and its
  `rate` is 0.0. For bursts, use `count`.
- **An outage of Kafka delays the events.** If a payment is sent again for 40 s, and its order was stored before the outage, their append times are
  40 s further apart. Use a `within_ms` of at least 60 s. `POST /v2/rules/validate` warns below that in Kafka mode.
- **The clocks of the brokers count, so synchronise them (NTP).** The time of a partition never goes back. If a broker takes over whose clock
  is behind, time stands still until it has caught up: more than 10 s are logged and counted (`append_time_steps_back`), and after a minute
  `/healthz` answers 503. A broker whose clock is ahead makes absences alert early. `broker_clock_difference_ms` shows the difference to the
  worker, and more than 5 s are logged. **A broker whose clock is behind by more than `--max-future-skew-ms` from the first record on makes the
  workers refuse all good events that have a `timestamp`**, because they seem to come from the future: `future_timestamps` grows, and they are lost
  unless there is a `--dead-letter-topic`. If the clock goes back later, the largest append time protects them; with `--event-time` only until the worker restarts
  or the partition moves. The worker does not ask its own clock instead: read late, an event from the future would look good to it. The clock of a worker should be right as well: it dates `emitted_at_ms`, and tells roughly when an absence is due.

**Time markers.** In a partition without new events nothing tells what time it is. So when an absence is due there, the worker writes a
*time marker* to the events topic and reads it back: a record without a value, with the header `patternstudio-time`. Everything
stored before it was then read, so a payment that waits in the log still cancels. A worker also writes one per topic when it starts, and one when
the first absence of a partition is pending, to compare the clocks. There is at most one per second and partition, and none with
`--event-time` or `CreateTime`.

- **Workers need the permission `Write` on the events topic.** If the marker at the start is refused, the worker ends with code 1 and names
  the permission. If it gets no answer, that is only a warning. If markers fail later for a minute while an absence is pending, `/healthz` answers 503: the
  absences then come late, not wrong.
- **The events topic must not be compacted.** A compacted topic refuses records without a key, and the worker ends with code 1 and says so.
- **Other programs that read the events topic must ignore records without a value.** A worker of 2.0 takes them for bad events.

### A worker that stood still

A container can be paused, a host can sleep and a flush can block. The broker may give the partitions to
another worker meanwhile, and the clock has jumped when the first worker goes on. Without a check it would then report
absences that the other worker has already seen cancelled. So when any single operation takes 5 s or more
(half of `session.timeout.ms` or `max.poll.interval.ms`, if that is less), the worker logs it, counts it in
`stalls`, and

- processes nothing, alerts nothing and saves nothing until the broker has confirmed that it still owns its partitions. It asks
  by committing the last committed offsets again, which the broker refuses if the worker is no longer in
  the group;
- if it still owns them, leaves the pause out of the time limits of open sequences and `all_of`, as after a
  restart. The timers start with the first record, or after 10 s without one. So a real absence alerts later by the
  pause and up to those 10 s.

Windows, `rate` and cooldowns are not moved: they are about the clock. If the broker does not answer, the partitions wait.
This applies to processing time by the clock of the worker; with event time or [append times](#the-time-setting-of-the-events-topic) there are no timers to stop, but the check of the ownership is the same.

Tested on the three brokers with `within_ms` 40 s: one worker blocked for 60 s, then the other paused for 60 s. Before
this check, 65 of 3 606 paid orders got an absence alert. With it, in two runs, none of 3 605 did, and all
911 unpaid orders were reported, at most 22 s late. The clock is only read between operations: a pause that
begins after the check and ends before the alert is sent is not noticed.

### State TTL

The state of a rule for a key goes away by itself when nothing in it can matter any more:

- a sequence or absence, when it alerts, is cancelled or reaches its `within_ms`;
- a window that alerts at its close, when it has closed;
- a window that alerts at every event, when its last event has left it. In processing time it stays a little longer, as long as the window but at most a minute, in case the
  clock is corrected backwards; in event time, for the allowed lateness;
- a cooldown, when it is over (and as much longer as a window).

So many keys that come once, such as order numbers, cost what is open now, not what ever came. (2.0.0 kept windows and cooldowns until the TTL.)
One case differs from 2.0.0: with `--event-time`, a rule in *processing* time sees events that are later than the watermark allows, and
such an event no longer finds a window that ended before the watermark.

What has no end of its own stays until the TTL, and without `--state-ttl-ms` for ever: a sequence or `all_of` without `within_ms`.

`--state-ttl-ms` removes the state of a rule for a key that had **no event for that long** (checked each second, by the
clock; in event time by the watermark). What it does to a rule:

- **Sequences and `all_of` with `within_ms`**, absences included, are not affected: open ones stay until their
  limit, however short the TTL is. A running cooldown stays too.
- **Windows** lose nothing if the TTL is **at least as long as the longest window** (or session gap). With a
  shorter one a count can start again from zero while its window is still open.
- **Sequences and `all_of` without `within_ms`** get the TTL as their limit: an `A` is forgotten when its key is quiet
  for that long, and a later `B` gives no alert. Give the rule a `within_ms` if it matters.

The compose file sets **one day** (86 400 000), because it cannot know your rules. It matters for memory only if you have sequences or `all_of`
without `within_ms`: then a day of their keys must fit.

### Capacity

What a worker can do depends on the **state that is open at the same time**, more than on the events per second. For each rule, count the keys
that are open: new keys per second x how long each stays (twice the window, but at most a minute more than the window; or the `within_ms` of a sequence that nothing completes).
Measured in the image of the workers (x86-64, Python 3.12, one rule, events with three fields):

| One key of | Memory | Time in each save |
|---|---:|---:|
| a counting window with 3 events | 1.2 KB | 10 to 20 µs |
| an open sequence with 1 event | 2.5 KB | 40 to 50 µs |

Longer events, and more of them in each window or sequence, need more: a sequence keeps whole events, a window only the time and the number (and, when it alerts at its close, its last event).

- **Memory.** A worker without state takes about 60 MB. While it saves a partition it needs 1.3 times the state of that partition on top. So with
  the limit of 512 MB of the compose files and two partitions of equal size, some 180 000 keys of such a window fit in one worker, or 90 000 open
  sequences. For more, set `PATTERNSTUDIO_WORKER_MEMORY` (for instance `1536m`; the default is `512m`) for `docker compose`, in the terminal or in
  `.env`, on every machine with workers. Or start more workers and give the topic more partitions **before the first start**.
  **Catching up after a stop needs much more.** Events that waited count as happening when the worker reads them, so in processing time the
  windows of a longer time are open at once, up to those of all that waited. The events in the queue of the worker take some 60 MB as well.
  In the run below, a worker that caught up at ten times the normal rate had up to 330 000 windows open instead of 36 500, and used
  800 MB. Memory can grow faster than `memory: ...` says so (a minute).
- **Updating a 2.0.0 that fell behind.** Do one of these two **before the first start of 2.0.1**:
  - Set `PATTERNSTUDIO_WORKER_MEMORY=1536m`, and set it back when the workers have caught up. That was enough for the worker above: it
    read all 3.3 million events without a stop, and every alert came once.
  - Or, if the events that wait do not matter any more, start with new topics and another group: the state and the backlog of 2.0.0 stay behind.

  With 512 MB the update of the saturated worker below ended in a loop: the system stopped it (exit code 137) five times in 8 minutes, and each time it
  went on from its last save. It did catch up, but some 229 000 orders gave their alerts again (same `match_id`). With any limit, orders that are open
  during the change can alert falsely, because their next event waits behind the backlog: 187 false absences here, next to 115 000 real ones, with a limit of 20 s.
- **Time.** Everything in a worker runs on one core. A save is all of a partition at once, and no event is processed meanwhile: 100 000 windows in
  one partition stop it for 1.7 s here, and for longer on a small computer. Up to 5 s are no problem for the group; after that the worker checks that it
  still owns its partitions (`stalls`). So prefer more partitions to larger ones. Saves together take about a tenth of the time up to 3 s for all partitions (some 175 000 windows
  here), and then more: a third at 10 s.
- **Events.** How many a second depends on the rules: [load-test.md](load-test.md) has figures for five simple ones, on a fast computer.
- **Writes to the disk.** Measured on the three arm64 boards of the lab, whose disk is an SD card (128 GB), with the HA stack of
  3.0 (one broker, worker, router and API on each, one routed rule), in January 2027:

  | On each board | Written to the card |
  |---|---:|
  | Before the stack | 5 MB/h (one board runs other services: 0.3 GB/h) |
  | The stack, no events | 0.75 to 1.2 GB/h (1.4 with those services) |
  | The stack, 10 events a second | 1.2 to 1.8 GB/h |

  Without events, on one board (0.9 GB/h in all): the broker 273 MB/h, of which its logs grow by 117 MB/h: 84 MB/h are the
  progress records of the routers (five transactions a second into each partition of each routed topic, [The
  router](#the-router)) and 28 MB/h the transactions of Kafka that carry them; the journal of the file system some 290 MB/h, two
  commits a second, as many as the no-op records that the controllers of Kafka append to their metadata log every 500 ms
  (`metadata.max.idle.interval.ms`) and write to the disk each time; the rest is written by the kernel for no service that can be
  told apart without root. Without a routed rule the routers write nothing. That is 20 to 45 GB a day on each card: choose a
  card, or better a disk, for that many writes.
- **Broker time costs about 1 µs per event.** Before each event whose append time is new, the worker moves the time of the partition and
  asks the engine what is due. This cost is the same for every event, so it shows only when the rules do almost nothing.
  `tests/benchmarks/runtime_bench.py` measures it with `--time append`. Two more options change the input: `--append-batch N` gives N records one
  append time, as a Kafka batch does, and `--shared` puts the events in a shared topic. It was measured on one x86-64 laptop (i7-13620H,
  Python 3.12) against 2.0.0, with the in-memory broker, and the runs varied by 7 to 10 %. It was not measured on arm64.

  | Workload | Throughput compared with 2.0.0 |
  |---|---|
  | 250 rules, the default of the benchmark | 0.93 to 1.04; shared topics 0.92 to 1.02 |
  | One trivial rule, a new append time at every record | 0.81 to 0.88; shared topics 0.79 to 0.86 |
  | One trivial rule, ten records per append time | 0.83 to 0.93 |
  | With `CreateTime`, as in 2.0, either workload | 0.95 to 1.10 |

  With one trivial rule a worker still reads over 100 000 events a second on one core, so the engine is rarely the limit there.
- **3.0 against 2.1.0.** `tests/benchmarks/compare_2_1.py --oracle-python PATH` runs each measure of design 13 of 3.0 in a fresh
  process of each version, seven times, and compares the medians; it also shows the median of the ratios of each round
  (`--kafka HOST:PORT` adds a worker on one broker). The order of the two versions changes with every round. On one x86-64
  development PC with Windows and Python 3.12, in January 2027 (arm64 below the notes):

  | Measure | 3.0 / 2.1.0 |
  |---|---|
  | Engine: the 18 rows of `engine_bench.py`, among them `r` (a regex rule in ten) | 0.96 to 1.08 |
  | Worker: the 10 rows of `runtime_bench.py` | 0.95 to 1.00; 0.96 to 1.01 in a second run of eight rounds |
  | One server without `--db`: four workloads, from 141 alerts per event to one per 10 events | 0.98 to 0.99 |
  | p99 from an event to its alert: one server without `--db`; a worker on Kafka | 1.02; 1.03 (13 to 16 ms, 2.1.0 13 ms) |
  | Memory per key of a small window; per open sequence | 1.00; 1.00 |
  | Start-up of one server; of a worker | 1.00; 1.04 |
  | Memory of one server; of a worker | 1.05; 1.06 |
  | Worker with an `Idempotency-Key` on every event, against 2.1.0 without | 0.83 to 0.88 with light rules; 0.97 to 0.99 with heavier ones |
  | One server with `--db`, against 2.1.0 without | 0.57 to 0.78 (three rounds) |

  Two features cost time that 2.1.0 does not spend:
  - **With `--db` one server ingests at 0.57 to 0.78 of the speed of 2.1.0**, because it writes every alert to its alert log in
    SQLite before it publishes it, so that no alert is lost over a restart. Over a whole run, with the snapshots and the
    rest of `--db`, that comes to about 13 µs per alert on that PC, in the process of the engine. The share depends on how
    many alerts the rules make for the work they do: 0.78 with about one alert per 10 events, 0.57 with 141 alerts per event.
    For the same reason an alert reaches the stream and the webhooks later. While alerts keep coming, the log writes one
    transaction at most every 100 ms, which an SD card can keep up with (below), so an alert waits up to that long: with
    250 light rules and 500 events a second the p99 from an event to its alert is 115 ms instead of the 4.3 ms of 2.1.0. The
    first alert after a quiet time is written at once. Without `--db` one server is as fast as 2.1.0.
  - **A worker checks every event with an id for a resend** (an event that the API took with an `Idempotency-Key`), which costs
    some 6 µs per event: it reads the id, checks it and notes it in the state of the partition, which the snapshots keep. This shows
    when the rules do little: 0.83 to 0.88 with 250 light rules (some 38 µs an event), 0.97 to 0.99 with 250 heavier ones (some 700
    µs). Events without an id cost nothing more.

  These rows were measured without a limit of the state (Windows has no container limit, and no `--max-state-bytes` was
  given). The Compose files give every container a memory limit, so there the estimate of the state is taken at each event
  and costs 40 to 80 % more engine time in the cases measured below ([The memory limit of the state](#the-memory-limit-of-the-state)).
  With such a limit these ratios have not been measured yet.

  The memory per key is counted with `tracemalloc`, in bytes that Python allocates; the growth of the RSS takes one of two values on
  either side, as the arenas of the allocator fall.

  On a Raspberry Pi 5 (arm64, Debian 13, Python 3.13 in a virtual environment, the files on its SD card), seven rounds, in January
  2027, with `--kafka` on three brokers of the same board:

  | Measure | 3.0 / 2.1.0 |
  |---|---|
  | Engine: the 18 rows | 0.97 to 1.07 |
  | Worker: the 10 rows | 0.98 to 1.00 |
  | Worker with an `Idempotency-Key` on every event, against 2.1.0 without | 0.88 to 0.90 with light rules; 0.97 to 0.98 with heavier ones |
  | One server without `--db` | 0.98 to 1.00; 0.93 for `quiet` (a run of 0.2 s) |
  | p99 from an event to its alert: one server without `--db`; a worker on Kafka | 1.01; 1.09 (median of the rounds 0.97) |
  | Memory per key of a small window; per open sequence | 1.00; 1.00 |
  | Start-up of one server; of a worker | 0.99; 1.07 (median of the rounds 1.00) |
  | Memory of one server; of a worker | 1.07; 1.08 |
  | One server with `--db`, against 2.1.0 without | 0.21 to 0.63; 0.76 for `quiet` (three rounds) |

  **One server with `--db` on an SD card** is bound by what the alert log writes to the card. Each commit writes again the
  pages it touches, above all those of the index of `match_id`, and SQLite waits for the card each time it copies its
  write-ahead log into the file. So the log writes few large transactions: at most one every 100 ms while alerts keep
  coming, up to 5000 alerts each, and it copies its log into the file every 40 MB instead of every 4 MB. On that board
  this took the rows from 0.11 to 0.27 of 2.1.0 to 0.21 to 0.63, and the p99 from an event to its alert at 500 events a
  second from 0.47 s to 0.13 s (4 ms without `--db`). The rows that write the most alerts gain the least: `a` (250 rules,
  176 alerts per event) writes about 1.4 KB to the card for each alert of some 290 bytes; on an Orange Pi 5 Plus of the lab,
  whose card writes faster, it reaches 0.44. With the file on tmpfs it reaches 0.55 of 2.1.0, as on the PC, so a faster disk
  gains up to that. Put the database of one server on a disk, not
  on an SD card, when the rules alert often.

A worker with too much to do says so: 503 on [`/healthz`](#is-a-worker-healthy) with `memory: ...` or `load: ...`, the same in the log, and
`process_memory_bytes`, `engine_state_size` (open keys, over all rules), `checkpoint_ms` and `partition_lag` in the metrics.

#### The memory limit of the state

A worker does not wait for the system to stop it when its state outgrows its memory: it **sheds** state.
`--max-state-bytes N` bounds the engine state of all its partitions together. Without the option the bound is **60 % of the memory
limit of the container** (`memory.max` of cgroups version 2, else `memory/memory.limit_in_bytes` of version 1); without a limit (or
outside Linux) there is none. One server with `--embedded` has the same bound: `PATTERNSTUDIO_API_MAX_STATE_BYTES` or
`serve --max-state-bytes`, with the same default. If the container runs without its own cgroup namespace, `memory.max` may not be
at the root of `/sys/fs/cgroup`: then no limit is found and there is no default bound, so set `--max-state-bytes`.

The rest of the limit is for Python and the client libraries (some 60 MB), the events that wait, and a save, which needs 1.3 times
the state of the partition it saves on top (above). The bound fits only if **state × (1 + 1.3 / partitions of the worker) + 60 MB ≤
the limit**. With 60 % that holds from about three partitions per worker of equal size; **with one or two partitions per worker it
does not**: a worker of 512 MB with one partition can reach 0.6 × 512 × 2.3 + 60 ≈ 770 MB while it saves, and be stopped. There, set
`--max-state-bytes` lower: (limit − 60 MB) / (1 + 1.3 / partitions), for instance 195 MB for one partition in 512 MB, 270 MB for two.
On the arm64 boards of the lab (Raspberry Pi 5, Orange Pi 5 Plus), in a container of 512 MB with one partition: at the default bound
(307 MiB) the container is stopped during the save; at 195 MiB the save succeeds with a peak of 479 MB, 94 % of the limit
(`scripts/lab/board/state_save.py`).

- **What is counted** is an estimate, taken after every change of a state: a constant for each key, each open sequence, each window
  entry and each container, plus the events that a sequence or a window that alerts at its close keeps (their fields and values).
  `tests/benchmarks/memory_estimate_bench.py` compares it with the memory that the process really takes: 100 000 keys, each with a
  sliding window of two events and two open sequences, took 592 MB, and the estimate was 565 MB (−4.6 %; Python 3.12, one x86-64
  laptop with Windows). `tests/unit/engine/test_state_shedding.py` runs it and wants it within 20 %. `state_bytes` in the metrics is the estimate.
  Taking it costs time at each event that changes a state, the more the more open sequences a key has: on the same laptop 6 µs an event
  (+40 %) with 50 000 keys of a window and a sequence, 20 µs (+80 %) with 1 000 keys of some ten open sequences each. Without a
  limit (no option and no container limit) nothing is measured and nothing costs. The results that a `regex` condition keeps, so
  that it searches a text once across events, are not counted either: for each such condition of a rule, whatever the number of
  keys, up to 64 texts of at most 64 characters (a few kilobytes) and the last longer text.
- **Which keys go.** When an event (or a watermark) leaves the state above the bound, the keys that were **updated longest ago** go
  first, over all rules and partitions of the worker, until it fits again. An event updates a key; a window that closes or a sequence
  that expires does not. A key that goes loses its open windows and sequences, as if it had never been seen: a later event of it starts
  afresh. The partition is saved again at its next checkpoint without it, so a restart does not bring it back.
- **Every key that goes is told.** It counts in `state_keys_shed{rule}`, and goes to the dead-letter topic as
  `{"kind": "state_shed", "rule_id", "key", "ts_ms"}` (with the header `patternstudio-incident: state_shed`; written with the other dead
  letters, before the offset is committed). At most 1 000 such records a minute: the rest count in `state_shed_records_omitted`, and
  still in `state_keys_shed`. If the save of the partition after that fails, the record is in the dead-letter topic while the
  last saved snapshot still holds the key: a restart from that snapshot brings the key back. One server with `--db` writes them to its alert log instead (table `incident_log`). The first shed is a `WARNING` in
  the log, and `/healthz` has the warning `state_shedding` for a minute after the last one ([Is a worker healthy?](#is-a-worker-healthy)).
- **What shedding costs.** Shedding keeps the worker alive, but the alerts change for the keys that went. Their open windows and
  sequences are gone, so those alerts are lost. And some alerts can come **again**, because nothing is kept of a key that went: its
  cooldown goes with it, so it can alert again within its cooldown; a window of "fewer than" (`<`, `<=`) can alert on the fresh
  state of its next event; and an `all_of` forgets the matches it remembered, so it needs all of them again.
- **One bound for everything.** The bound is shared by all rules and partitions of the worker: many new keys of one busy rule shed
  the quiet keys of the others.
- **What to do.** Give it more memory, or more workers and partitions, or shorter windows and `within_ms`, or a `--state-ttl-ms`.

**2.0.0 and 2.0.1 with the same events** (one worker each with 512 MB, two partitions, 160 new orders a second, about 930 events a second for an hour; the
window lasts 150 s and the TTL one hour, so an hour here is like a day with a window of one hour):

| | 2.0.0 | 2.0.1 |
|---|---:|---:|
| Open keys after 6 min / 57 min | 68 900 / 220 700 | 36 500 / 36 600 |
| Memory after 6 min / 57 min | 198 / 467 MiB (peak: the limit) | 149 / 154 MiB (peak 168) |
| Processor | 95 to 100 % from minute 6 on | 28 to 38 % |
| Events waiting at the end | 2.02 million of 3.3 million | 0 |
| Alerts | late by the backlog; 27 000 absences false, and as many pairs missing | 2 304 000 expected; 0 missing, 0 false, 0 repeated |

The false absences come from the backlog: the second event was read more than the 20 s of the rule after the first ("Backlog" above). The 24 h run of 2.0.0,
with longer limits, had none. This was one fast computer. The run of 24 h on three small ones has not been repeated with 2.0.1.

## Failure handling

- **Backoff.** Each partition has one consecutive-failure count fed by record processing, watermark
  advance, sink flush and snapshot load. The first failure rebuilds the partition at once, the `n`-th
  waits `min(backoff_max_ms, backoff_base_ms * 2^(n-2))` of clock time (defaults 100 ms and 30 s;
  `partition_backoffs`). A rebuilt partition resumes from its last good snapshot; the source
  partition is paused meanwhile when the source supports it.
- **Poison records: only engine errors.** A record on which the engine raised (in practice only with
  `WorkerConfig.strict`, as the lenient engine isolates rule errors and counts `rule_errors`) is quarantined to the
  dead letter after `quarantine_after_resets` (5) failures at the same offset, and skipped on
  replay. Quarantined offsets are remembered in memory only: a restarted worker re-learns them.
- **A sink outage never dead-letters.** A sink `emit` or `flush` failure is never poison: the
  partition is reset with backoff and every match is delivered once the sink recovers. A
  `FatalSinkError` (for example a fatal Kafka producer error) is the exception: it propagates out of
  `step`/`run` without a checkpoint and the process must restart (CLI exit 4).
- **Dead letter.** Undecodable records (not UTF-8, not strict JSON, not an object, bad `timestamp`,
  timestamp too far ahead, nesting too deep, Kafka tombstones on the events topic) and poison records go to the optional
  `DeadLetterSink.put(record, reason)` and are counted (`dead_lettered`); the record is consumed
  either way. A failing `put` is counted (`dead_letter_failures`) and the record is still consumed.
  Under the CLI bad records are counted, and the first one of each partition is
  logged (undecodable and too far ahead separately). They are **stored only with `--dead-letter-topic
  NAME`**: the topic then gets the original key and value, and the headers `reason`, `topic`,
  `partition`, `offset` and `timestamp`, and `patternstudio-stream` as the record had it. Whoever sends the event again must
  copy that last one, or it counts for the default stream of a shared topic. Create the topic first and restrict who reads it: it holds event data.
  If the record is too large for the topic (the producer allows 1 000 000 bytes, headers included), only its
  headers are stored, with `value-left-out` and its size. To keep such records whole, raise
  `message.max.bytes` with `--producer-config` and `max.message.bytes` of the topic.
  A dead letter that cannot be delivered in 10 s is lost and counted (`dead_letter_undelivered`); it
  never stops the partition for more than 2 s. After a crash the same record can be there twice. In Python,
  `MemoryDeadLetter` and `KafkaDeadLetter` implement the sink.
- **Rules that validation refuses by now.** If a snapshot holds a rule that a newer release refuses, that
  rule is left out with its open runs, logged and counted (`snapshot_rules_skipped`). The other rules keep
  theirs.
- **Corrupt snapshots.** A corrupt snapshot (unreadable, wrong partition, rejected restore, or
  `next_offset` past the log end) is counted (`snapshot_corrupt`) and by default the partition
  restarts fresh from the committed offset, **losing its open runs**. With
  `fail_on_corrupt_snapshot=True` (fail closed) the assignment fails and is retried with backoff so an
  operator can repair or delete the snapshot; the partition processes nothing meanwhile. The Python API
  exposes this flag; the CLI has no option for it.
- **To delete one snapshot** by hand, stop every worker first. In a state directory, delete its file. In a state topic:

  ```
  python -m patternstudio.runtime delete-state --bootstrap HOST:PORT --state-topic patternstudio.state --topic patternstudio.events --partition 2
  ```

  Add `--group` if it is not the default, and `--kafka-config-file` or the `PATTERNSTUDIO_KAFKA_*` variables for TLS and
  passwords. The partition then starts without open sequences and windows, at the committed offset. The other partitions keep theirs.
- **Rule errors** are isolated by the engine (`rule_errors`) and a slot that keeps failing is
  quarantined (`engine_quarantined_slots`).
- **`WorkerConfig.strict` is a test aid** (Python API only; the CLI has no option for it). It makes
  the engine raise on rule errors. Strict errors raised while firing deadlines (watermark advance)
  are not tied to a record, so they are never poisonable: the partition is reset and blocked with
  backoff until the rule is fixed or removed.
- **Sequence bounds.** One partition key of a rule holds at most 1000 open runs (the oldest are dropped,
  `engine_runs_evicted`), and a repeating step without a maximum (`"max": null`) holds at most the
  `max_run_events` that its rule states (default 1000; 2.1 had 200 for every rule), clamped to
  `--max-run-events-cap` (10 000, logged once per rule when it clamps). A run that would bind one more
  to that step is **dropped without a match**: an **overflow**. It is counted in `engine_runs_capped`,
  `engine_rule_runs_capped{rule="..."}` and `run_overflow{rule="..."}` (Prometheus
  `patternstudio_run_overflow_total`), logged with the rule's name (at most every ten minutes per
  rule), and written to the `--dead-letter-topic` as a JSON record
  `{"kind": "overflow", "rule_id": "...", "key": "...", "ts_ms": ...}` with the header
  `patternstudio-incident: overflow` (`key` is the value of `partition_by`: the text itself for one
  text value, else a JSON list, `""` without it; `ts_ms` the time of the event). An API started with
  the same `--dead-letter-topic` shows the count and the last time on the rule. An event read again
  after a takeover overflows again and is written again; the API counts it once. With `A, one or more
  B, C`, a C that comes after 1 001 B's is missed at the default. If that many events are normal,
  raise the rule's `max_run_events`, or give the step a `max` that covers them: a sequence in which
  every step has a `max` is never cut (its maxima may add up to 1000; a rule with more is refused). A
  `within_ms` or an `until` helps only if it ends the sequence before it has that many events.
  The cost of long runs: with
  `skip: "no_skip"` a rule such as "one or more B" emits up to `max_run_events` alerts per event, each
  with up to that many events. In one measurement that took 5.5 ms per event and 0.65 MB of snapshot per
  partition key at 200, and 108 ms and 16 MB at 1000.
- **Memory bounds.** `MemoryDeadLetter` keeps at most 10 000 records by default (oldest dropped);
  pass `capacity=None` for an unbounded list.

### A broker that hangs

A broker that hangs without closing its connections (a paused machine, a full disk that blocks) keeps a request until
`socket.timeout.ms`, although its partitions soon have a new leader. The default of librdkafka is 60 s. The
worker sets 10 s, because it waits in two places:

- **The producer of the alerts.** Each flush gives up after 10 s and repeats the partitions, so the alerts of all partitions wait.
- **The consumer of the events.** The partition reads nothing while its timers go on. If this takes longer than the
  rest of a `within_ms`, an absence alerts although the event that cancels it is stored ("Backlog" above).

Tested by pausing one of three brokers for 120 s, one run each unless noted, `within_ms` 40 s. **These runs used state files**
(`--state-dir`) and an earlier build with `confluent-kafka` 2.16.2. The broker led a partition of the
events and one of the alerts, and did not coordinate the group:

| `socket.timeout.ms` of producer / consumer | 60 s / 60 s | 10 s / 60 s (two runs) | 10 s / 10 s (two runs) |
|---|---:|---:|---:|
| Latest absence alert after its deadline | 65 s | 48 and 54 s | 11 and 17 s |
| Paid orders with a false absence alert, and none for the pair | 0 of 3 508 | 20 of 3 511, 21 of 3 551 | 0 of 3 510, twice |
| Failed flushes | 9 | 0 and 1 | 0 and 2 |
| Alerts sent more than once | 4 363 | 0 and 19 | 0 and 323 |

No event and no real absence was lost in any run. The first column has no false absences probably because the
blocked flushes also stopped the timers. **An absence with a `within_ms` under about 15 s can still alert
falsely** while a broker hangs: in the last column the events of a partition waited for up to 12.5 s.
If the broker that hangs also coordinates the group, the workers lose their partitions and get them back: in one run with
10 s / 10 s, 0 of 3 548 false absences and the latest one after 22 s.

**With the state in a topic** and the default of 10 s / 10 s, one run each with the current build:

| The broker that hangs | does not coordinate the group | coordinates the group |
|---|---:|---:|
| Latest alert of a single event | 23 s | 52 s |
| Latest absence alert after its deadline | 22 s | 64 s |
| Paid orders with a false absence alert | 0 of 3 549 | 0 of 3 547 |
| Alerts sent more than once | 149 | 894 |
| Saves that failed | 2 | 6 |

The delay is longer with the coordinator because several waits of 10 s come one after the other: a flush of the alerts, the reading of
the state after the partitions moved, and the saves. Nothing was lost and no worker ended.

`--producer-config` and `--consumer-config socket.timeout.ms=...` change the values;
`PATTERNSTUDIO_KAFKA_SOCKET_TIMEOUT_MS` and the configuration file change both. Raise the one of the consumer if a fetch needs
longer than 10 s on a slow connection.

**With `--state-dir`** a worker can also wait without a limit for the commit of its offsets, while the coordinator of the group
hangs. The [watchdog](#the-watchdog) then ends it after two minutes. Seen with one broker that was frozen for 105 s: a worker
with `--watchdog-s 30` ended, and one with the default of 120 s went on when the broker was back. With `--state-topic` both went on.

## Co-partitioning limit

Events are partitioned by the **producer's** key, and the worker does not repartition. A rule is only
guaranteed correct if the fields that make the producer's message key are all in the rule's
`partition_by` (the key fields are a **subset** of `partition_by`, and not empty unless every event has
the same key). For example, events keyed by `plant` suit a rule with `partition_by: ["plant", "line"]`,
but events keyed by `plant` and `line` do not suit `partition_by: ["plant"]`. A rule without
`partition_by` needs all its events in one Kafka partition (one constant key). Otherwise the events of one logical partition key may be spread over several Kafka partitions, each with
its own engine state, and sequences, windows and absences over that key are silently wrong. Producers
must be configured with this in mind; nothing in the runtime detects a violation. The API's Kafka backend
keys the events it ingests by its `event_key_fields` setting and refuses rules that break this condition
(409 `partition_key_mismatch`).

## Several streams in one topic

A rule can join events of several streams, such as "order without payment", if they are in **one shared topic**. Start
the workers with `--shared-events TOPIC` in place of `--events`, and the API with `--shared-events-topic TOPIC`. The Compose files do so.

**The stream of an event** is the first of these that the record has:

1. the Kafka header `patternstudio-stream`, a stream name in UTF-8. The API always writes it;
2. the top-level field of the event that `--stream-field NAME` of the workers gives, for producers that cannot set headers. The
   field stays in the event. Add the option only [when every API writes the header](api.md#from-one-stream-to-a-shared-topic);
3. the default stream of the topic: `default`, or the one in `--shared-events TOPIC=STREAM`. So a topic of one stream can become shared
   as it is, and its old events still count.

A name has 1 to 64 letters without accents, digits, `_`, `.` and `-`. A record with another name, or with the header twice and
different values, goes to the dead letter.

**The key.** All events that a rule joins must have the same message key, so all streams of the topic use the same key
fields, with the same names, and `partition_by` of the rule has all of them ([Co-partitioning limit](#co-partitioning-limit)). If one stream says
`user` and another `user_id`, the producer has to rename one: there is no setting for it.

### Producing without the API

**Every producer of the topic must send a key to the same partition as the API. If one does not, rules miss events, absences alert falsely, and nothing
reports it.** Two complete programs do it right; both read events from standard input and are tested against the API:

- [`examples/shared_topic_producer.py`](../examples/shared_topic_producer.py), with `confluent-kafka`;
- [`examples/SharedTopicProducer.java`](../examples/SharedTopicProducer.java), with `kafka-clients` and Jackson, for Java 19 or newer.

The bytes of the key, with the fields in the order of `PATTERNSTUDIO_API_EVENT_KEY_FIELDS`:

| Key fields | Values | Key |
|---|---|---|
| one | text `A-1` | `A-1`, as it is, in UTF-8 |
| one | number `7`, `7.0` | `7` |
| one | `true`, `false` | `1`, `0` |
| one | `null`, or the event has no such field | `null` |
| one | empty text | `""` (two quotes) |
| several | `A-1` and `7` | `["A-1",7]`: JSON without spaces, letters with accents as they are |
| none | | `all` |

In JSON, `"`, `\` and control characters are written as `\"`, `\\`, `\n`, `\r`, `\t`, `\b`, `\f`, and the other ones below 32 as `\u001f`, in small letters. A fraction is
written with the fewest digits that give the same number, as Python does (`0.5`, `1e-05`). It is easier to use text or whole numbers as keys. The API also takes
lists and objects; the examples refuse them.

**The partition** is the CRC32 of the key, as an unsigned number, modulo the number of partitions. That is the partitioner `consistent` of
librdkafka. Its default, `consistent_random`, does the same for a key that is not empty, and none is empty here. **The Java client uses another one
(murmur2)**, so a Java producer computes the partition and gives it with each record, as the example does. Tools and connectors that are built on the Java client,
such as `kafka-console-producer.sh` and Kafka Connect, choose the partition as it does.

### What to know

- **Order.** Two events meet in the order in which they are in the partition. If different producers send an order and its payment at the same
  moment, either can be first. If the payment is, a sequence "order, then payment" does not match, and **"order without payment" gives a false
  alert**. If that can happen, send both from one producer, the second after the first. For a rule that waits for both events, an `all_of`,
  which takes any order, is another way; for an absence there is none.
- **Misspelled names.** `paymnet` is a valid name that matches nothing. Look at the metric `events_without_rule`, and at `stream_events`, which counts
  the events of each stream. The API answers with a warning if the stream is not registered and any other is.
- **Give every worker of the group `--shared-events` before you create rules that join streams.** One without it takes all events
  of the topic for its own stream, so joins are lost, and absences can alert falsely, even after the partition has moved to a worker with the option:
  - if the rule uses the stream of that worker, it rejects the rule, and removes it with its open sequences from the saved state of each partition it takes over;
  - if not, it **accepts the rule without a word** and keeps the open sequences, but never sees the events that continue or cancel them.

  So `rule_rejected` does not show every case. Watch `foreign_stream_events`, which must stay at 0: it counts the events whose header names another
  stream, and the log has a warning. A worker of 2.0 has neither.
- **With `--event-time`, all streams of a partition have one watermark.** A stream whose timestamps are behind those of the others is late
  and can be dropped, so set `--max-out-of-orderness-ms` for the slowest. Events of streams that no rule reads, or with a misspelled name, move the watermark too.
- **Sending a dead letter again:** copy its header `patternstudio-stream`, or the event counts for the default stream.

### Rules over several topics

The worker keeps one engine per `(topic, partition)`, so **events of different topics never meet in one
rule**. A rule that needs them together would miss its matches, and "order without payment" would
alert although the payment arrived. The worker therefore rejects such a rule when it arrives, with the
reason in the log, `rule_rejected` and `Worker.rejected_rules()`; a previous version of it stays
active until the worker restarts. Rejected are rules in which a sequence, a window, an `all_of` or a cooldown

- covers streams that come from more than one topic (one stream fed by two topics counts), or
- covers a stream that this worker is fed and another one that it is not.

Branches of an `any_of` are independent, so each may use its own topic. A rule none of whose streams is
fed is accepted and does nothing here, since other workers may share the rules topic. If its topic is in truth a shared one, that
loses joins ([What to know](#what-to-know)).

- `--events TOPIC=STREAM` gives one topic to one stream and ignores the header. With `--events-topic` the API answers 409
  `streams_not_joinable` for any sequence, window or `all_of` over several streams. Two kinds of events in one stream can still be told apart by
  a field (`type == "order"`, `type == "payment"`).
- **A worker with two shared topics** rejects a rule that keeps state, a cooldown included, unless all streams of the rule have a topic
  of their own in `--events`: any other stream may be in both shared topics. Use one shared topic, or one group of workers for each.

## The router

An API with `--config-topic` takes the rules above too: it records a **route** for each in the config topic
([Routes](api.md#routes-rules-over-several-topics-and-any-key)), and routers copy the events of the route's source topics
into its internal topic `patternstudio.routed.<fields>`, keyed by the rule's `partition_by`. There every event of one key is
in one partition, whatever topic it came from.

```
python -m patternstudio.runtime route --bootstrap kafka:9092 --config-topic patternstudio.config \
    --rules-public-key /certs/rules-signing.pub --dead-letter-topic patternstudio.deadletter --metrics-port 9103
```

Required: `--bootstrap` and `--config-topic` (that of the API). Options: `--group` (default `patternstudio-router`),
`--instance-id` (see below), `--transaction-timeout-ms` (see below; default that of librdkafka, 60000),
`--consumer-config KEY=VALUE` (repeatable, for the consumer of the sources only, as
`session.timeout.ms=10000`; `group.id`, `isolation.level`, `enable.auto.commit` and `auto.offset.reset` are refused: exactly
once needs them as they are), `--progress-margin-ms` (1000, below),
`--rules-public-key FILE` (at most twice), `--dead-letter-topic`, `--kafka-config-file` and the
`PATTERNSTUDIO_KAFKA_*` variables ([Connecting with TLS and SASL](#connecting-with-tls-and-sasl)), `--metrics-port`,
`--metrics-host`, `--metrics-token-file`, `--metrics-tls-cert`/`--metrics-tls-key`, `--metrics-insecure` (as for a worker,
[Metrics](#metrics)), `--watchdog-s` (120; exit code 6, [The watchdog](#the-watchdog)) and `--log-level`. Exit codes: 0 after
SIGINT or SIGTERM, 1 when it cannot go on (see the log), 2 for invalid options, 3 without the `kafka` extra.

**Copies in transactions.** The routers of one group share the partitions of the source topics; run any number, for example one per
machine. A router reads `read_committed` and copies each batch in one Kafka transaction, together with the offsets of its
group: `begin_transaction`, the copies, `send_offsets_to_transaction`, `commit_transaction`. It never commits offsets
otherwise. If a transaction fails it is aborted, or, if the producer cannot go on (fenced, for instance), a new producer
with the same transactional id `<group>.<instance id>` settles it; then the router reads again from the committed offsets of
the group. So a reader `read_committed` of a routed topic, as the workers are, sees each event once. The instance id is by
default the host name and the process id; give each router of a group its own `--instance-id` if they share a host name. A
router that stops after SIGINT or SIGTERM finishes the transaction under way and leaves its group. While the coordinator of
the group or of the transactions is away (a broker restarts), the copies stop for up to a minute: that shows as
`router_lag`. A router that is killed and started again with the same `--instance-id` settles the transaction that it left
open at once. One that stands still (a paused container, a host that sleeps) keeps it open until the broker aborts it after
`--transaction-timeout-ms`: until then no `read_committed` reader of the routed partitions that it wrote to reads past it, so
the routed rules there wait, and its partitions go to another router of the group after the session timeout of its consumer
(45 s by default of librdkafka). The HA file gives each router its own id, a transaction timeout of 10 s and a session
timeout of 10 s (`--consumer-config session.timeout.ms=10000`), as for the workers.

**Source and progress.** Each copy has the header `patternstudio-source` = `<topic>:<partition>:<offset>:<append time>` of
the event that it copies (one that the source record had is replaced). Every fifth of a second a router with routes writes a
*progress record* into every partition of each routed topic, in a transaction of its own: no value, the header
`patternstudio-progress` with, for each source partition that it reads, the append time and the next offset of the last
record in a committed transaction, and the number of partitions of each source topic. A source partition with nothing left to
copy (its position is its end, asked of the broker) is bounded by the clock of the router, read before it asked, less
`--progress-margin-ms` (1000): an event appended later has a later append time as long as the clocks of the router and of the
brokers differ by less than that. Keep them within it (NTP, [Clocks](high-availability.md)).

**The workers of routed rules.** A worker started with `--routed-events CONFIG_TOPIC` (the config topic of the API) follows
its routes and `["meta"]`, and reads the routed topics of the routes besides its events topics, as shared topics. A routed
topic is joined when a route names it, and left when its route is removed, without a restart; each is a rebalance of the
group. Whether a rule needs a route, and which, the worker decides from the rule and `["meta"]`, as the API did, not from the
route records: the rules topic may be read ahead of the config topic. A routed rule runs on the partitions of its routed
topic and on no other, every other rule on those of the events topics only, so no event counts twice, once in its source and
once as a copy. The worker needs Read and DescribeConfigs on the config topic, Describe on the groups with the prefix
`patternstudio-config-`, and Read on the topics with the prefix `patternstudio.routed.`; it writes nothing there. With
`--rules-public-key` only signed route records count; `["meta"]` is not signed (below). Every worker of a group needs the
option: one without it runs a routed rule on the events topic, where the events of one key of the rule are spread over the
partitions. A routed rule runs on the copies only, which start with its route (no backfill, below), and it is one hop later
than a rule on the events topic; the extra latency is measured in `tests/integration/test_routed_rules.py` (on the
development PC at 200 events per second). A source topic other than the events topic (a stream of another topic) needs Read
for the routers too.

**Order and time of a routed partition.** The worker runs the copies of a routed partition in the order of their sources,
by append time, then topic, partition and offset, not in the order in which the routers wrote them, and its time is that of
the sources: it holds each copy until every partition of every source topic of the routes is past it, by the copies and the
progress records, and then moves the time of the partition to the least of those bounds. So a routed rule sees the events as
a rule on one topic of all of them would, and an absence fires when the sources say that its time is up: a router that
fails over, is killed or stands still makes the routed rules wait, it does not reorder them, nor make an absence fire early.
No time marker goes into a routed topic; the progress records of a router whose sources are quiet move the time. With
`--event-time` the events keep the times in their field, still run in the order of the sources, and the idle timeout of a
routed partition (`--idle-timeout-ms`) counts on the time of the sources, the least bound, instead of the clock of the
worker: a quiet routed partition goes idle once every source is past its last copy by the timeout, and a router that stands
still holds the idle watermark back instead of letting an absence fire while its events may still come. The wait is
a fifth of a second and the margin when all is well. A copy held longer than `--routed-max-wait-ms` (300000), or beyond
`--routed-max-held` copies in one partition (20000), is run anyway, in order, with the time that it brings
(`routed_forced`); a copy that comes after a later one ran is run at once, at the time reached (`routed_late`). Each is logged
once per partition, and a copy held for a minute gives the warning `routed_waiting` in `/healthz`. **Memory:** a held copy
takes its value and about 0.5 KB besides, so 20000 copies of 1 KB are about 30 MB in one routed partition, and a worker holds
that for each routed partition that it owns at most: count it in its memory limit (512 MB in the HA file), and lower
`--routed-max-held` with large events or many routed partitions per worker. The default holds about 5 minutes of a routed
partition that gets 60 copies a second, which covers a failover of the routers (about 20 s). The checkpoint of a routed
partition keeps the last copy that ran and the bounds, and commits the offset of the oldest copy still held: after a restart
or a rebalance those copies are read again, and the ones that ran are passed over. A record of a routed topic without the
source header goes to the dead letter (`routed_without_source`).

**No backfill.** A route copies only the events that arrive after it: for each source of a route the router keeps the time of
the route record that first named that source (its timestamp in the config topic), and does not copy a record of the source
whose timestamp is older; it is consumed all the same and counted in `router_older_than_route`. A route added later on a source
that other routes already copy starts at its own record; a route removed and written again starts at its new record; a record
that changes a route (another rule, another source) keeps the time of the sources that it had. A new group still reads a
source from the start of its log, but copies nothing older than the route. The times are those of the records: the
`CreateTime` of the API's producer in the config topic (or the append time if the topic has `LogAppendTime`) against the
`CreateTime` or append time of each event, so clocks that differ by seconds move the border by as much. Limits: a route record
without a timestamp gives its sources no start (everything is copied); and once the config topic is compacted (Kafka compacts
a segment only after it is closed, by default after 7 days) the first record of a route can be gone, so a router started
later takes the time of the newest one left: if it was that far behind, events between the two are not copied.

**Each copy** holds the value of the event as it is and its headers, with:

- the key: the compact JSON list of the values of the key fields, normalised as the API normalises event keys, so that
  `1`, `1.0` and `true` give `[1]`, and `"u1"` gives `["u1"]`; an object or a list is one text (its JSON with sorted keys);
- `patternstudio-event-id`: that of the event if it has one (the API gives it with an `Idempotency-Key`), otherwise
  `route:<source topic>:<partition>:<offset>`. A worker drops a second copy of an event with an id of the API
  ([Resent events](#resent-events)); an id `route:...` it ignores, as the transactions make each copy exact already;
- `patternstudio-stream`: the stream of the event, by the rule the API uses to name the source topics. A topic other than the
  events topic of the API holds the stream of its name: the copies of topic `payments` are of stream `payments`. The events
  topic holds the default stream of the API; if it is shared (`--shared-events-topic`), each record keeps the stream that
  its header names, and one without that header is of the default stream. A router does not read `--stream-field`. In any
  other topic a header that the record had is replaced.

The default stream, the events topic and whether it is shared come from the `["meta"]` record of the config topic: nothing is
copied before the router has read it, and a change of it is followed at once.

**Refused records.** A time marker in a source topic is skipped. A record without an append time (a source topic with
`CreateTime`) is not copied: the routed rules run in the order of the append times, which a time chosen by a producer says
nothing of. It goes to the dead letter with the reason `source_not_append_time`, is counted in `router_not_append_time` and
is logged once per topic; set `message.timestamp.type=LogAppendTime` on such a source. A record whose value is not a JSON object, or that lacks a key
field of one of its routes, goes to `--dead-letter-topic` with the reason `route_key_missing` (followed by the cause when the
value cannot be read). A key field is a top-level field, as `partition_by` reads it: `a.b` is the field named `a.b`, not `b`
inside `a`; a field whose value is `null` is there. A copy that the broker refuses for itself (too large for the routed topic,
for instance) aborts its transaction; when the record comes again it goes to the dead letter with the reason
`route_copy_failed: <error>`, and the other records are copied, so one record never stops the router. Without
`--dead-letter-topic` such records are only counted. The dead letters are not in the transaction: the router writes those of a
batch after its transaction is committed, then waits up to 2 s for the dead-letter topic to confirm them, so an aborted batch
writes none and a record is there once. Lost are the dead letters of a batch whose router dies between the commit and their
delivery, and those that the topic refuses: counted in `router_dead_letter_failures` (a write or a wait that failed) and the
gauge `router_dead_letter_undelivered`. A routed topic that is missing, or that the router may not write, makes every transaction fail: the router stays
unhealthy and tries again.

**Routes change while it runs.** Before each batch the router looks at the routes that it has read, and subscribes to the
sources of all of them. A route added or removed is followed without a restart; records of a source that no route needs any
more are consumed without a copy.

**Signed routes.** The API signs the route records, their removal too, with the key that signs the rules
([Signed rules](high-availability.md#signed-rules)). With `--rules-public-key` a router takes only route records with a valid
signature of one of the keys over the name of the config topic, the key and the value; it skips any other, keeps the route as it
was, and counts it in `patternstudio_router_route_records_invalid_total{reason="signature"}` and the warning `route_records_invalid`
of `/healthz`. The log says `route record invalid: offset=N reason=signature` and why. A route written before the API had a signing
key is refused in the same way, and nothing is copied for it until the API writes it again. The API writes a route only when
it changes: disable one of its rules and enable it again (each change writes the route, signed). Without
`--rules-public-key` every route record is taken, and the log says so at the start. Known limits:

- **`["meta"]` is not signed** in 3.0. Whoever may write the config topic can change the default stream, the events topic or
  whether it is shared, and so the stream header of the copies; a `["meta"]` of a newer format, or one that cannot be read, stops
  the reading of the config topic until a restart (the router is then unhealthy and copies for the routes that it has). No
  route can be added or changed that way.
- **A signed route record written again** later, an older one for instance, is valid again, as for the rules: each record
  carries its own signature, and nothing says which one is the newest. Keep the permission to write the config topic to the APIs.

**Metrics** (same endpoint, token and TLS options as a worker): counters `router_copied` (copies in committed transactions),
`router_transactions`, `router_aborts`, `router_producers_replaced`, `router_dead_lettered`, `router_dead_letter_failures`,
`router_time_markers_skipped`, `router_older_than_route`, `router_consumer_errors`, `router_progress_records`,
`router_not_append_time`,
`router_route_records_invalid` (label
`reason`); gauges `router_routes`, `router_dead_letter_delivered` and `router_dead_letter_undelivered` (of the dead-letter topic),
`router_lag` (labels `topic`, `partition`: the end of a source partition minus the position of the router) and
`process_memory_bytes`. `/healthz` is `starting` until the config topic is read, and `unhealthy` when the config topic cannot be
followed, when its transactions have failed for a minute without one committed (the reason names the last error), or when there
are records to copy and no transaction was committed for a minute. **Alert on** a growing `router_lag`,
`router_aborts` or `router_producers_replaced` that keeps growing, `router_dead_letter_failures`, `router_dead_letter_undelivered`,
`router_not_append_time` (a source topic without append times) and `router_route_records_invalid_total` that grows.

## CLI

```
python -m patternstudio.runtime worker --bootstrap kafka:9092 \
    --events sensors=default --state-topic patternstudio.state \
    --event-time --max-out-of-orderness-ms 2000 --metrics-port 9100
```

Required: `--bootstrap`, `--events TOPIC=STREAM` or `--shared-events TOPIC[=DEFAULT_STREAM]` (both repeatable, for
different topics), and `--state-topic` or `--state-dir`
([Where the state lives](#where-the-state-lives)). A second
`--events` adds an independent topic, not a join (see
[Rules over several topics](#rules-over-several-topics)). A topic of `--shared-events` holds several streams, which one
rule can join: each record names its stream in the header `patternstudio-stream`, or else in the top-level field that
`--stream-field NAME` gives (add that option only
[when every API writes the header](api.md#from-one-stream-to-a-shared-topic)); one that names none is of the default stream (`default`). A record that names no valid
stream, or one that `--events` takes from another topic, goes to the dead letter. Only the default stream may come from
an `--events` topic too; rules that keep state on it are then rejected. So is a rule on
a stream whose name no record can carry (letters, digits, `_`, `.` and `-`, at most 64), unless `--events` feeds it. All workers of a group need the
same options. Common options:
`--group` (default `patternstudio-worker`), `--rules-topic` (`patternstudio.rules`), `--alerts-topic`
(`patternstudio.alerts`), `--event-time`, `--max-out-of-orderness-ms`, `--idle-timeout-ms`, `--max-future-skew-ms` (3600000),
`--state-ttl-ms`, `--max-run-events-cap` (10000), `--event-dedup-window-ms` (600000) and `--event-dedup-max-keys` (200000)
([Resent events](#resent-events)), `--max-state-bytes` (60 % of the memory limit of the container: [The memory limit of the state](#the-memory-limit-of-the-state)), `--snapshot-every-events` (1000), `--snapshot-every-ms` (5000), `--poll-max` (500),
`--metrics-port`/`--metrics-host` (127.0.0.1)/`--metrics-interval-ms`, `--metrics-token-file`, `--metrics-tls-cert`/`--metrics-tls-key`,
`--metrics-insecure` ([Metrics](#metrics)), `--rules-public-key FILE` (at most twice: run only rules that the API signed,
[Signed rules](high-availability.md#signed-rules)), `--routed-events CONFIG_TOPIC` (the routed rules,
[The router](#the-router)), `--routed-max-wait-ms` (300000) and `--routed-max-held` (20000) (how long and how many copies of
a routed partition are held for their order, [The router](#the-router)), `--rules-catchup-timeout-s`
(0 = wait forever), `--watchdog-s` (120), `--dead-letter-topic`, `--kafka-config-file`,
`--consumer-config`/`--rules-config`/`--producer-config KEY=VALUE` (extra
librdkafka properties of one client), `--log-level`. `--lateness-ms` is a deprecated alias of
`--max-out-of-orderness-ms`.

A second command, `delete-state`, removes one snapshot from a state topic ("Failure handling" above). A third, `route`, runs
a router ([The router](#the-router)).

**Version of the Kafka client.** The `kafka` extra installs `confluent-kafka` from 2.4 to before 2.16, and the images use
2.15.1. With 2.16.0 and 2.16.2, the first save after a restart of the broker never returns, whatever its timeout says. The
same was seen several times with 2.15.1, when brokers of a cluster of three were killed. A worker therefore leaves such a client behind
after 15 s and makes a new one (`state_hung_calls`). The limit stays, because each of these calls costs 15 s.

### Connecting with TLS and SASL

The workers and the API read the options to connect to Kafka from the same places, which keeps passwords
off the command line. Any librdkafka property about the connection works (`security.*`, `sasl.*`, `ssl.*`,
`socket.*`, `client.*`, `reconnect.*` and a few more); another one is refused, exit code 2.

- **Variables:** the property in upper case with `_` for `.`, after `PATTERNSTUDIO_KAFKA_`:

  ```
  PATTERNSTUDIO_KAFKA_SECURITY_PROTOCOL=SASL_SSL
  PATTERNSTUDIO_KAFKA_SASL_MECHANISM=SCRAM-SHA-512
  PATTERNSTUDIO_KAFKA_SASL_USERNAME=patternstudio
  PATTERNSTUDIO_KAFKA_SASL_PASSWORD=...
  PATTERNSTUDIO_KAFKA_SSL_CA_LOCATION=/certs/ca.pem
  ```
- **A file** of `key=value` lines with the names of librdkafka (`sasl.password=...`), `#` for comments, named
  by `--kafka-config-file` or `PATTERNSTUDIO_KAFKA_CONFIG_FILE`. It suits a mounted secret.

The variables that Kubernetes adds for a Service called `patternstudio-kafka` (`..._SERVICE_HOST`, `..._PORT`
and so on) are ignored.

The connection to the state topic uses the variables, the file, and the connection options of `--consumer-config` and
`--producer-config`.

Variables win over the file, and the options of one client (`--consumer-config` and the like) win over both.
Values are never logged. If the Kafka client refuses an option, the error gives only its name. Do not put passwords in `--consumer-config`: arguments are
visible in the process list. OAuth works only with the methods that librdkafka runs by itself (`oidc`).

The lines that the Kafka library writes about connections go to the log (`patternstudio.kafka.client`), at
most one per minute of each kind and client, with the number of lines left out.

Startup: the metrics endpoint comes up first (`/healthz` is 503 with the status `starting` until the worker exists),
the rule feed is caught up **before** the event consumer joins its group, then the worker runs until
SIGINT/SIGTERM, checkpoints every partition (flush, save, commit) and leaves the group. A new
`--group` or a group without committed offsets reads the topic from the **earliest** offset
(`auto.offset.reset=earliest`) and replays the whole history, re-alerting it. `auto.offset.reset=latest` does
**not** change that: the worker starts a partition without a committed offset at 0. To start at the end, commit the
offsets of the group before its first start, with
`kafka-consumer-groups.sh --bootstrap-server HOST:PORT --group NAME --topic TOPIC --reset-offsets --to-latest --execute`.

| Exit code | Meaning |
|---:|---|
| 0 | clean stop (signal) |
| 1 | runtime failure: fatal or unknown consumer error; rules topic or state topic missing or unavailable for 60 s, e.g. a misspelt `--rules-topic`; a topic with settings that lose rules or state; a rules topic that was created again or has several partitions; a compacted events topic with append times; transactions that do not work; a missing permission |
| 2 | invalid arguments |
| 3 | the `kafka` extra is missing (`pip install patternstudio[kafka]`) |
| 4 | fatal alerts producer error (`FatalSinkError`) |
| 5 | rule feed catch-up timeout (`--rules-catchup-timeout-s`) |
| 6 | the [watchdog](#the-watchdog) ended a worker that hung |

Run the worker under something that starts it again when it exits: `restart: unless-stopped` in the compose files, systemd or
Kubernetes elsewhere.

### The watchdog

The saves are protected against a Kafka client that never returns ("Version of the Kafka client" above). Any other call that
hangs would stop a worker without a trace: the process lives and its log is
silent. A thread therefore measures how long the current call takes. After `--watchdog-s` (120 s, or twice
`session.timeout.ms` if that is more; 0 turns it off) it logs where the worker hangs and ends the process with
code 6. Nothing is saved, so the partitions go on from their last snapshot, on another worker or on this one after its
restart, and some alerts can come twice.

It measures one call, not the time without events. A running worker waits for a broker with calls that return after 15 s at most, so an
outage does not end it (tried with a broker that was down for two and a half minutes). The exception is `--state-dir` with
[a broker that hangs](#a-broker-that-hangs). A process that was frozen as a whole, or a computer that slept, is not
taken for one that hangs. A worker that **starts** without a broker exits with code 1 after 60 s.

From half of that time on, [`/healthz`](#is-a-worker-healthy) answers 503 with the reason `no progress for N s`.

### Is a worker healthy?

`/healthz` answers 200 or 503 with JSON: `{"status": "ok"}`, or `"starting"` or `"unhealthy"`, and, for a client with the
[token](#metrics) or when the worker has none, `"reasons"`, a list with what is wrong:

```json
{"status": "unhealthy", "reasons": ["events: no progress: patternstudio.events[2] cannot be read (for 64 s)"]}
```

The status code is the same with and without the token, so a health check needs none. The reasons name topics, partitions and
brokers, which is why a client without the token does not get them. A worker tries again after nearly every failure of Kafka, so it
can live and do nothing. It answers 503

- while it starts, and when the [watchdog](#the-watchdog) sees one call that takes too long;
- when for 30 s it could not make sure that it has every rule change ([When a broker is cut off](#when-a-broker-is-cut-off));
- when for a minute the worker has used 90 percent or more of the memory limit of its container (Linux);
- when it does not keep up: for ten minutes a partition has been behind by more than it processes in a minute (and by 1000 events or more), and
  never got closer. One that is catching up is healthy;
- when a partition makes no progress for a minute: it cannot be taken over, its alerts cannot be written, its state or its offset
  cannot be saved, the leader of its events does not answer, or the topic holds events that the consumer does not get (after 20 s of
that the worker connects again: [When a broker is cut off](#when-a-broker-is-cut-off)). A failed save
  is repeated after `--snapshot-every-ms`, or after `checkpoint_pause_ms` if that is longer: if it is more than a minute, the worker is unhealthy from the second failure on;
- when for a minute it has had no partition while some partitions of the events topics have no owner in the group. Right after the topics are
  created a consumer can join its group before the brokers know the partitions, and then gets none for ever. The log has a `WARNING` that names the
  topics and the group, and the worker joins again with a new consumer; it is healthy again once it has a partition. A worker that has none because
  the others have all of them is healthy. To ask, the user of `--consumer-config` needs Describe on the group, which Read gives.
  After it joined again it asks every 10 s, so it is healthy again soon if the group says that every partition has an owner; the new consumer
  itself gets another minute. The health check waits at most 10 s for the group; a later answer is taken at its next look. A question that has had no
  answer for two minutes is a `WARNING` that names the group and the topics: until it ends, an empty assignment is not noticed;
- when some partitions of the events topics have had no owner in the group for a minute, while the worker has partitions
  (`partial_assignment`, 3.0): with several events topics, the group can be shared out while the brokers know only some of them, and the
  partitions of the others stay without an owner for ever. A worker that has partitions asks the group once a minute; after a
  minute of partitions without an owner it logs a `WARNING`, gives up its partitions as in a rebalance (it saves their state and commits
  their offsets) and joins again with a new consumer. Every worker of the group does so; the first rebalance that gives out every
  partition ends it. Partitions added to a topic are given out within 10 s (`topic.metadata.refresh.interval.ms`), well within the minute.
  It uses the same question to the group as above: while that question hangs, partitions without an owner are not noticed either.

The worker goes on trying, and answers 200 again when it succeeds. The change to 503 is an `ERROR` in the log
(`not healthy: ...`), the way back a `WARNING`. What to do about memory and load: [Capacity](#capacity).

A client that may see the reasons also gets `"warnings"` when there are any: what is not as it should be but does not make the
worker unhealthy, with the status code unchanged:

- `event_dedup_shedding`: keys of resent events were forgotten because of `--event-dedup-max-keys` since the start, and a batch sent
  again may count twice ([Resent events](#resent-events)). Raise the option, or lower `--event-dedup-window-ms`.
- `state_shedding`: in the last minute the engine state went over `--max-state-bytes` and the keys updated longest ago were dropped
  ([The memory limit of the state](#the-memory-limit-of-the-state)). It goes away a minute after the last shed.
- `routed_waiting`: a copy of a routed partition has waited for a minute for the other sources ([The router](#the-router)).

**An outage of Kafka makes every worker unhealthy** after 30 s to a minute. So use `/healthz` for alarms and as a readiness check, not
to restart workers (a liveness probe of Kubernetes): the watchdog ends a worker that has to be restarted. The compose files use it as health check:
`docker compose ps` shows `unhealthy`, and Docker does not restart a container for that.

### Permissions

The least that works on a cluster with ACLs, tried with SCRAM-SHA-512 on Kafka 3.8 (the lines about `--config-topic` with PLAIN).
`deploy/ha/init.sh` gives them to the users of `docker-compose.ha.yml`:

| User of | Resource | Operation |
|---|---|---|
| Worker | events topics, rules topic | Read |
| Worker, without `--event-time` | events topics with `LogAppendTime` | Write, for the [time markers](#the-time-setting-of-the-events-topic) |
| Worker | alerts topic, and the dead-letter topic if there is one | Write |
| Worker | state topic | Read, Write |
| Worker | group `GROUP` (`--group`) | Read |
| Worker | transactional ids with the prefix `GROUP-state-` | Write |
| Worker, better with | groups with the prefixes `patternstudio-rules-` and `GROUP-state-reader-` | Describe, see below |
| Worker, better with | rules topic, state topic | DescribeConfigs: without it nobody checks that the topics are compacted, and the log warns |
| Worker, better with | events topics | DescribeConfigs: without it the worker checks neither the time setting nor its permission to write markers, and the log warns |
| Worker and API, better with, on three or more brokers | every topic they use | DescribeConfigs: without it nobody checks that the topics [survive a lost broker](#topics-and-a-lost-broker), and the log warns |
| API | rules topic, events topics | Write |
| API | alerts topic | Read |
| API with `--dead-letter-topic` | dead-letter topic (the overflows of the rules) | Read |
| API | groups with the prefix `patternstudio-api-` | Read |
| API with `--config-topic` | config topic, rules topic | Read, Write |
| API with `--config-topic` | webhooks topic | Read, Write |
| API with `--config-topic` | transactional id `CONFIG_TOPIC-writer` | Write |
| API with `--config-topic`, better with | config topic, rules topic, webhooks topic | DescribeConfigs, as for the workers |
| API with `--config-topic`, better with | groups with the prefixes `patternstudio-config-` and `patternstudio-rules-` | Describe, see below |
| API with `--config-topic`, better with | group `patternstudio-worker` | Describe: without it a config topic of format 1 moves to format 2 without looking for workers of 2.1 (see [One major version in each tier](#one-major-version-in-each-tier)), and the log warns |

Describe on topics need not be granted: it comes with Read and Write. The groups with Describe belong to readers that never join
them. Without that right everything works, and the log has a `GROUP_AUTHORIZATION_FAILED`, but each reader asks again for ever, and the brokers log every
refusal: with three workers and three APIs that was at a rate of 100 to 200 MB a day in `kafka-authorizer.log`, which Kafka does not delete by itself.

What happens if one is missing, as tried:

| Missing | What happens |
|---|---|
| Worker: events Read, group Read | exit code 1 within seconds, and the log says what was refused |
| Worker: events Write, if the topic has append times | exit code 1 within seconds, and the log says what was refused |
| Worker: events DescribeConfigs | warning in the log |
| Worker: rules Read, state Read, state Write, transactional ids Write | exit code 1 after 60 s, and the log says what was refused |
| Worker: alerts Write | runs without alerting and repeats; error in the log, `/healthz` 503 after a minute |
| Worker: dead-letter Write | warning; a refused record is counted, but not kept |
| API: rules Write | rule changes answer 502 `deploy_failed`; reason in the log |
| API: events Write | 503 `backend_unavailable`; reason in the log |
| API with `--config-topic`: Read or Write on the config topic or the rules topic | exit code 1 within seconds, and the log names the user, the operation and the topic |
| API with `--config-topic`: Read on the webhooks topic, or Read on the group `patternstudio-api-webhooks` | no webhook is delivered; the log names the permission |
| API with `--config-topic`: Write on the webhooks topic | webhooks are delivered, but their progress is not stored, so after each change of the instance all alerts since the last stored progress are sent again; the log names the permission. It is tried again every minute |
| API with `--config-topic`: transactional id Write | exit code 1 after about a minute, and the log names the user and the id |
| API: alerts Read, groups Read | `GET /v2/alerts` and its stream answer 503 `alerts_unavailable`; the log names the permission |

If a permission is taken away from a running worker: without events Read or group Read it ends with code 1. Without rules Read, state Write, alerts Write
or the transactional ids it goes on trying, `/healthz` answers 503 after 30 s to about a minute, and it recovers by itself when it has the permission again.

### One major version in each tier

All workers of a consumer group run one major version, and so do all API instances of a config topic: there is no rolling
upgrade from 2.1 to 3.0 inside a tier. Workers are upgraded first, then the API instances. This is checked:

- Every Kafka client of a worker or a router says `patternstudio-worker/<version>` as its `client.id`, and every one of the API
  `patternstudio-api/<version>`; a `client.id` in the options is replaced. Releases before 3.0 set none, so they show `rdkafka`.
- At its start a worker asks for the members of its group (`Describe`, which Read on the group gives). If one has a client id that
  does not begin with `patternstudio-worker/3.` (the same major version, with its dot), the worker exits 1 and names them:
  `group 'patternstudio-worker' has 2 member(s) of another version: rdkafka (x2)`. Stop every older worker first; one that was
  killed stays a member for its session timeout.
- An API instance that finds a config topic of format 1 does not move it to format 2 while the group `patternstudio-api-webhooks`
  or the group `patternstudio-worker` has members of another major version: those of 2.1 would no longer read the config topic or
  the rules. It exits 1 and names them. It needs Describe on `patternstudio-worker` (`deploy/ha/init.sh` gives it). An instance of
  2.1 refuses a config topic of format 2 by itself.

If the brokers do not answer, or refuse the question, the log has a warning and the start goes on, so a cluster with the
permissions of 2.1 and a first start are never blocked.

### Topics and a lost broker

If the cluster has three or more brokers, a worker and the API look at their start whether each topic they use has at least three
replicas and `min.insync.replicas` of at least 2 and below the number of replicas, no matter whether the topic or the broker sets it. With
less, the loss of one broker can stop a topic or lose what it confirmed; with `min.insync.replicas` as high as the replicas, it stops every
write. One warning then names the topics and their values, and the gauge `topics_not_durable` says how many there are at least: topics that
could not be read are not in it, and if no other one is weak there is no sample. Another warning names those. The process starts all the same. With
one or two brokers no topic is listed, though the second warning can still appear if Kafka does not answer.

- The worker asks with the connection options of its events consumer (`--consumer-config`), so that user needs Describe and DescribeConfigs
  on the other topics too.
- A broker that is down is counted only if it holds a replica of one of these topics.
- If Kafka stops answering just then, a worker starts up to about 20 s later; the API does not wait.
- The check is not repeated: after three tries without an answer, or after a change of the topics, restart the process.

## Metrics

`GET /metrics` (Prometheus text 0.0.4), refreshed every `--metrics-interval-ms`, and `/healthz` are on `--metrics-port`.
`/healthz` tells [whether the worker does its work](#is-a-worker-healthy). Counters are named `patternstudio_<name>_total`, gauges
`patternstudio_<name>`.

The endpoint listens on `127.0.0.1` unless `--metrics-host` says otherwise. In a container that would hide it from everything
outside, so the compose files pass `--metrics-host 0.0.0.0` there and publish the port on `127.0.0.1` of the machine. It serves 16
connections at once, for about 15 s each at most, and closes any further one.

**Who may read it.** Without options, anyone who reaches the port. So a worker refuses to start (exit code 2) with a `--metrics-host`
that is not loopback (`127.0.0.1`, `::1`, `localhost`) unless it has one of these:

- `--metrics-token-file FILE`: a file with one token, read at the start (restart the worker after a change). `/metrics` then needs
  `Authorization: Bearer TOKEN` and answers 401 without it; `/healthz` gives its reasons only with it. Make one with
  `openssl rand -hex 24 > metrics.token`, readable only by the user of the worker. Prometheus sends it with
  `authorization: {credentials_file: /etc/prometheus/metrics.token}` in the scrape config. Both compose files use it.
- `--metrics-insecure`: you know that only trusted machines reach the port. The log has a `WARNING` at the start. No compose file
  of this repository uses it.

**HTTPS.** With `--metrics-tls-cert FILE --metrics-tls-key FILE` (both, PEM, the key without a password) the endpoint speaks TLS 1.2
or newer only; without them, plain HTTP, which shows the token to whoever can read the network. Use a certificate of the CA of
the HTTP endpoints, `deploy/ha/make-certs.sh api DIR NAME ADDRESS...` ([Certificates and passwords](high-availability.md#certificates-and-passwords)),
or of any other CA that Prometheus trusts (`tls_config: {ca_file: ...}`); never the certificate of a broker. The files are read at the
start.

- Counters: `records`, `events`, `matches`, `rule_updates`, `rule_rejected`, `rule_errors`,
  `rules_reconciled`, `dead_lettered`, `future_timestamps`, `dead_letter_failures`, `records_quarantined`, `unknown_topic`,
  `partitions_assigned`, `partitions_revoked`, `assign_failures`, `assign_existing`,
  `snapshots_restored`, `snapshot_corrupt`, `snapshot_rules_skipped`, `partition_resets`, `partition_backoffs`,
  `records_discarded`, `checkpoints`, `checkpoint_ms` (processor time to make and write the snapshots), `checkpoint_failures`, `checkpoint_skipped`, `commit_failures`,
  `watermarks`, `watermark_errors`, `semantics_mismatch`, `seek_gaps`, `seek_gaps_accepted`,
  `seek_pending_discards`, `rules_reconcile_skipped`, `metrics_publish_failures`, `metrics_publish_timeouts`,
  `stalls`, `append_time_steps_back` (the clock of a broker went back by more than 10 s),
  `time_markers_written` and `time_marker_errors` (records without a value, with which a worker asks a quiet partition for the time
  when an absence is due, [Time markers](#the-time-setting-of-the-events-topic)),
  `stream_events` (label `stream`: events of each stream, for the first 100 names, the rest under `other`), `events_without_rule`
  (events of a stream that no enabled rule reads: a misspelled name, for example) and `foreign_stream_events` (events of an
  `--events` topic whose header names another stream: the topic is probably a shared one, and needs `--shared-events`),
  `event_repeats_dropped` (resent events dropped before the engine), `event_dedup_keys_shed` (keys of resent events forgotten
  because of `--event-dedup-max-keys`), `event_ids_invalid` (records whose `patternstudio-event-id` was ignored:
  [Resent events](#resent-events)), `state_keys_shed` (label `rule`) and `state_shed_records_omitted`
  ([The memory limit of the state](#the-memory-limit-of-the-state)), and `routed_forced`, `routed_late` and `routed_without_source` (copies of routed topics
  run out of the order of their sources, or without a source: [The router](#the-router)).
- Gauges: `partitions_owned`, `partitions_pending`, `partitions_backing_off`, `partitions_broker_time` (they take the time from
  the append times of the log), `partitions_create_time` (their last record had no append time), `broker_clock_difference_ms`
  (clock of the broker minus clock of the worker, the largest over the partitions; absent while it is not known), `checkpoint_pause_ms`, `process_memory_bytes`,
  `process_memory_limit_bytes` (see [Capacity](#capacity)), `state_bytes` and `state_bytes_limit` (the estimate of the engine state and its
  bound: [The memory limit of the state](#the-memory-limit-of-the-state)), `topics_not_durable` ([Topics and a lost broker](#topics-and-a-lost-broker)), `rules`,
  `rules_rejected`, `routed_held` (copies of routed topics held for their order), `engine_late_dropped`, `engine_rule_errors`, `engine_evicted_partitions`,
  `engine_quarantined_slots`, `engine_runs_evicted`, `engine_runs_capped`, `engine_rule_runs_capped` (label `rule`), `run_overflow` (label `rule`, a counter), `engine_state_size`, per
  partition `partition_next_offset` and `partition_lag` (labels `topic`, `partition`), `sink_*`, `rule_feed_*`, `source_*`, `state_*` and `dead_letter_*` from the components. With a state topic: `state_saves`,
  `state_save_failures`, `state_saved_bytes`, `state_loads`, `state_hung_calls`.
- Of the certificates: `certificate_days_left` (label `file`: each file of `ssl.ca.location`, `ssl.certificate.location` and
  `--certificate`, the days until its first certificate ends, below 0 once expired; read at each scrape) and `certificate_unreadable`
  (1 for a file that cannot be read). Below 30 days the log has a warning at the start and once a day: [Renewing the certificates](high-availability.md#renewing-the-certificates).
- Of the rule feed: `rule_feed_position` (how far it has read), `rule_feed_end` (how far the topic reaches, as far as the worker knows),
  `rule_feed_unconfirmed_seconds` (since when no majority of the brokers confirmed that there is nothing newer; some
  seconds are normal), `rule_feed_reconnects`, and `rule_records_invalid_total` with the label `reason` (records of the
  rules topic that hold no valid rule, above).
- Of the consumer of the events: `source_reconnects`, how often it connected again because the leader of one of its partitions
  seemed cut off ([When a broker is cut off](#when-a-broker-is-cut-off)).
- **Alert on** (growth means something is wrong): `snapshot_corrupt` (open runs lost), `snapshot_rules_skipped`
  (a rule and its open runs left out), `stalls` (the worker stood still for seconds),
  `checkpoint_failures` and `commit_failures` (offsets do not advance, replay grows),
  `partition_resets` and `partition_backoffs` (a partition keeps failing), `records_quarantined`,
  `dead_letter_failures` and `dead_letter_undelivered` (skipped records were lost), `rule_errors` and `engine_quarantined_slots` (a
  rule is faulty), `assign_failures` (snapshot store unreachable), `rule_rejected`,
  `semantics_mismatch`, `future_timestamps` (a producer's clock is wrong), `event_dedup_keys_shed` (resent batches may count twice), `state_save_failures`, `state_hung_calls` (each Kafka client left behind keeps its threads, which count against the `pids_limit` of `docker-compose.ha.yml`: restart the worker if it grows), and a growing `partition_lag` (the worker falls behind). On `process_memory_bytes` near `process_memory_limit_bytes`. Also on `/healthz` other than 200, on `partitions_pending` above 0 for more than
  a minute, and on `patternstudio_rules_position` of the API above `patternstudio_rule_feed_position` of a worker for more than a minute.

## Docker compose

`docker-compose.runtime.yml`: single-broker Kafka (KRaft), its topics and permissions, two workers, and the [`/v2` API](api.md)
on port 8000. The topics are those of the three machines, made by `deploy/ha/init.sh` with one replica (service `kafka-init`, at
every start; a topic that exists is left as it is): `patternstudio.events` with [append times](#the-time-setting-of-the-events-topic)
and 3 partitions or `PATTERNSTUDIO_EVENT_PARTITIONS`, `patternstudio.rules` compacted with 1, `patternstudio.alerts` with 3,
`patternstudio.dead-letter` with 1, `patternstudio.state` compacted with 6, and the topics `patternstudio.config` and
`patternstudio.webhooks` that only the API of the three machines uses. What Kafka holds, the state of the workers included, is in
the volume `kafka-data`.

**Security.** Every listener of the broker, those inside the stack and the controller's too, has TLS and a password (SASL PLAIN),
and Kafka refuses what no [permission](#permissions) allows. The workers log in as `worker`, the API as `api`, and your programs as
`producer`, which may only write events; `broker`, the broker itself, may do everything. The API signs every rule, and the workers run
only signed rules ([Signed rules](high-availability.md#signed-rules)). The API serves HTTPS, and the metrics of the workers need a
token. The service `init` makes all of it at the first start, with `deploy/ha/make-certs.sh one-node` and
`deploy/ha/new-cluster.sh one-node`, in the directory `secrets` next to the file, and changes nothing that exists afterwards:

| In `secrets` | What it is |
|---|---|
| `ca/ca.pem`, `ca/ca.key` | the CA of the broker; Kafka clients trust `ca.pem` |
| `ca/api-ca.pem`, `ca/api-ca.key` | the CA of the API; clients of the API trust `api-ca.pem` |
| `kafka/` | the key and the certificate of the broker (for `kafka`, `localhost` and `127.0.0.1`), and the passwords of the four users in `users.env` |
| `worker/` | the login of the user `worker`, the token of the metrics and the public key of the rules |
| `api/` | the login of the user `api`, the key and the certificate of HTTPS (for `localhost` and `127.0.0.1`), and the private key of the rules |
| `producer.properties` | the login of the user `producer`, for your programs |

Each service mounts only its own directory, read only, so the workers never hold the key of the broker or the private key of the
rules. Files with a secret have mode 600 and belong to the user of their service (1000 for Kafka, 10001 for the workers and the API);
on Linux read them with `sudo`. `producer.properties` belongs to the owner of the directory `secrets`: make it yourself before the
first start (`mkdir secrets`) to read it without `sudo`. git and the build of the images ignore the directory. `docker compose down -v`
keeps it; to start with new passwords and certificates, delete it after `down -v` (on Linux with `sudo`).

Your programs on the same machine reach Kafka at `127.0.0.1:29092` (`PATTERNSTUDIO_KAFKA_PORT` changes the port) with
`secrets/producer.properties`, a file for `PATTERNSTUDIO_KAFKA_CONFIG_FILE` ([Connecting with TLS and SASL](#connecting-with-tls-and-sasl)),
whose CA path holds from the directory of the compose file. Other clients based on librdkafka take the same five lines. A Java client
takes `security.protocol=SASL_SSL`, `sasl.mechanism=PLAIN`, `ssl.truststore.type=PEM`, `ssl.truststore.location=secrets/ca/ca.pem` and
`sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="producer" password="...";`. A tool of
Kafka runs as the user `broker` through the service `kafka-init`:

```
docker compose -f docker-compose.runtime.yml run --rm kafka-init kafka-topics.sh --describe
docker compose -f docker-compose.runtime.yml run --rm kafka-init kafka-console-consumer.sh --topic patternstudio.alerts --from-beginning --max-messages 1
```

All ports are published on `127.0.0.1` only. **Use Docker 28 or newer:** with older releases, computers in the same network segment
can reach ports that are published on `127.0.0.1`, [as Docker says](https://docs.docker.com/engine/network/port-publishing/).
The service `kafka-init` refuses Docker Engine below 28 when Compose passes its version:
`export PATTERNSTUDIO_DOCKER_ENGINE=$(docker version --format '{{.Server.Version}}')` before `docker compose`.
Without `PATTERNSTUDIO_API_TOKENS` in the environment the API refuses everything but its health check and the files of the
[web console](api.md#authentication), which is at <https://localhost:8000/ui/>. Each service has a memory limit (`mem_limit`; for the
workers `PATTERNSTUDIO_WORKER_MEMORY`), the workers can write only to `/tmp`, and the API to its volume and `/tmp`. Docker keeps up to
30 MB of log for each service. The workers have a [health check](#is-a-worker-healthy). The images are pinned by digest: update the
digests to get security fixes of the base images; `PATTERNSTUDIO_IMAGE_TAG` changes the tag of the images that the file builds
(`dev`). The workers forget what has no end of its own after a day without events ([State TTL](#state-ttl)).

```
mkdir -p secrets
docker compose -f docker-compose.runtime.yml up -d --build --wait
# rules:  key = rule_id, value = rule JSON (empty value deletes the rule), signed by the API
# events: topic patternstudio.events, shared by all streams: the header patternstudio-stream names the stream of an
#         event, "default" without it; key events by the rules' partition_by
# alerts: topic patternstudio.alerts, key = match_id
# API:     https://localhost:8000/v2/health, with the CA secrets/ca/api-ca.pem
# metrics: http://127.0.0.1:9101/metrics and http://127.0.0.1:9102/metrics, with the token of secrets/worker/metrics.token
```

`tests/integration/test_stack_ports.py` starts this stack from a copy of the tree and checks that every published port refuses a
client without TLS, without a password or without a token; `tests/integration/test_quick_start.py` runs the Kafka quick start of the
README. The other integration tests need a broker without passwords, `tests/integration/docker-compose.three.yml`:
`docker compose -f tests/integration/docker-compose.three.yml up -d`, then
`PATTERNSTUDIO_KAFKA=127.0.0.1:27092,127.0.0.1:27093,127.0.0.1:27094 python -m pytest -m integration tests/integration`.

**From 2.1.** The stack of 2.1 had no passwords. Its volumes stay: the first start of this file makes `secrets`, `kafka-init` adds the
permissions to the topics that exist, and the API signs the rules of its database again when it starts. Programs that wrote to
`127.0.0.1:29092` without a password need `secrets/producer.properties` now. `docker-compose.cluster.yml` and
`docker-compose.worker.yml` are gone: see the next section.

## Workers on several machines

The stack of one machine keeps Kafka to itself. For workers on several machines, use the three machines of `docker-compose.ha.yml`
([Three machines](high-availability.md)): any one of them can fail. Further machines run only workers, with the profile `worker` of
the same file and the `worker.env` of `deploy/ha/new-cluster.sh`. They log in as the user `worker-extra`, which may do what
`worker` may do, so its password is not the one of the workers of the three machines, and they get the partitions of the same group
([Adding workers](high-availability.md#adding-workers)).

After some seconds, a worker that connected logs `rule feed caught up` and `joining group 'patternstudio-worker'`. One that cannot
connect repeats `rules topic 'patternstudio.rules' unavailable` for 60 s, exits with code 1 and starts again. The line with `FAIL`
tells why:

| The log says | Reason |
|---|---|
| `Connect to ... failed: Connection refused` | nothing listens there: wrong address or port |
| `Connect to ... failed` after some seconds | a firewall, or the machine is off |
| `Authentication failed: Invalid username or password` | not the password of `worker-extra` of this cluster |
| `certificate verify failed` | `ca.pem` is not the one of the cluster, or the address is not one in the certificate of the broker |

- **To add or remove a machine**, start or stop its workers. Its partitions move with their state. A machine
  that dies is noticed after `session.timeout.ms` (10 s in these files).
- **More workers than partitions** of the events topic leave some idle. Decide the number of partitions before
  the first start: adding some later sends keys to other partitions, away from their state.
- **Clocks.** Synchronise them (NTP), those of the brokers above all; see [the time setting](#the-time-setting-of-the-events-topic), and "Hosts whose
  clocks disagree" above for a topic without append times.
- Use the same release and the same worker options everywhere, because a partition can move to any worker.

## Embedded use

The same core runs without Kafka: `MemoryBroker`, `MemorySource`, `MemoryRuleFeed`, `MemorySink`,
`MemorySnapshotStore`/`FileSnapshotStore` and `ManualClock` are the in-process implementations used by
the tests and the benchmark (`tests/benchmarks/runtime_bench.py`).

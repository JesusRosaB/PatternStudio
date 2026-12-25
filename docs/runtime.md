# PatternStudio v2 runtime guide

Status: pre-release, 2.0.0.dev0.

The runtime (`patternstudio/runtime/`) runs the v2 engine over a partitioned event log: a
`worker` consumes events, applies rules deployed through a compacted topic, snapshots its state,
commits offsets after the snapshot and emits matches to a sink. Design background:
`docs/superpowers/specs/2026-12-13-patternstudio-v2-design.md` section 5.4. Throughput numbers:
`docs/decisions/2026-runtime-throughput.md`.

**Broker address.** With the compose files of this repository, use `127.0.0.1:29092` from the host, not
`localhost:29092`. The ports are published on IPv4 only, and some systems try `localhost` as `::1`
first, where nothing listens: connections then time out, not every time.

## What is NOT verified

**Verified against one real broker (2026-12-25), not soaked.** On a Windows host with Docker Desktop
29.10.2, `apache/kafka:3.8.0` single node (KRaft) and `confluent-kafka` 2.16.2:

- `tests/integration` (18 tests, about 5 minutes), always with worker processes:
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
    With a separate `--state-dir` for each worker the same test fails, as it should.
- The compose stack with both images: workers and API start, a stopped worker or API (SIGTERM) exits
  with code 0, and both containers run without root.
- The broker of that stack killed for 33 s, twice, by hand: nothing had to be restarted, accepted events
  were not lost, and absences cancelled after the outage did not alert. The workers lost their
  partitions and skipped the save and the commit, as `on_lost` intends.
- That stack with a read-only file system and memory limits, and a record that is not JSON: it reached the
  dead-letter topic with its reason.
- A listener with SASL (`SASL_PLAINTEXT`, mechanism `PLAIN`): the API and a worker connected with the
  `PATTERNSTUDIO_KAFKA_*` variables and an alert came through; with a wrong password the worker logged the
  refusal without the password. SCRAM was not tried.
- **Workers on "several machines", as separate containers** on one computer: the first stack and two more, each with its own network and
  no shared volume, connected over TLS and a password as in [Workers on several machines](#workers-on-several-machines).
  In two runs of four minutes workers were killed, frozen for 30 s, cut from the network for 35 s,
  added and stopped, with sequences, absences and counting windows open and a rule changing every 3 s: no alert was missing or
  false among 67 608, and 2 percent of them came twice after the failures.
  Clients without TLS, without a login, with a wrong password or without the certificate were refused.
- `scripts/load_test.py` at 5 000 events/s for 60 and 90 s with a killed worker: no alert lost.

**Verified against three brokers (2026-12-25).** One laptop, replication factor 3, `min.insync.replicas` 2,
two workers and the API, about 200 events/s through the API (300 in the run of 35 minutes). At the end the events and alerts topics were
read completely and compared with what the API had accepted. The runs with a frozen worker (60 s) and with a
hung broker were repeated with the current worker; the others ran shortly before it got the check described in "A
worker that stood still":

- **Changes of leader.** Eight kills of a broker and two freezes, in two runs, each broker away for 23 to 132 s, among them
  leaders and the coordinator of the group. No accepted event, pair or absence was lost, no absence was false, and
  nothing needed a restart. Absence alerts came up to 72 s late.
- **Workers killed** 14 times in 12 rounds, twice both at once: the same result, absences up to 54 s late.
- **Workers evicted** by `max.poll.interval.ms` (a blocked main thread) and by `session.timeout.ms` (a
  paused container), for 25 s and for 60 s: they join again by themselves. The broker **refuses the commit** of
  a worker that lost its partitions (`UNKNOWN_MEMBER_ID`). See "A worker that stood still" below.
- **35 minutes without a fault:** 626 359 events, 387 760 alerts, none missing, false or repeated.

What these runs showed as limits:

- **`rate` is too high after every stall and every takeover.** The events that waited are read in a burst ("Backlog" below).
  In the runs with a frozen worker and with a hung broker, 30 to 40 of the 40 devices that send one event a second got
  alerts of a rule for 5 a second, many of them with values of 150 and more.
- **A broker that hangs** without dying holds up alerts longer than one that dies (see [A broker that hangs](#a-broker-that-hangs)).
- **One dead leader blocks the ingestion through the API for every partition.** After each broker kill nearly
  all requests got 503 for 5 to 27 s, mostly 13 to 15 s, although the other partitions had a leader: a batch
  in which nothing was confirmed stops the whole topic for 5 s. Nothing is lost if clients send again, but an event can
  then be stored twice (19 and 26 of them in two runs). Producers that write to Kafka directly are not affected.

Not covered: two brokers down at once, a network partition between brokers, a full disk, SCRAM, event-time rules and
rule changes during such faults, the state topic with more than one broker, a run of hours, and machines that are really separate, with
their own clocks and a real network between them. Everything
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
  record timestamp. An event more than `--max-future-skew-ms` (default one hour) ahead of the worker's
  clock is not processed: it is dead-lettered and counted in `future_timestamps`. One such event, from
  a device with a wrong clock or a producer that sends microseconds, would otherwise move the
  event-time watermark ahead of everybody else, and every later event would be dropped as late, also
  after a restart. An event under the limit still moves the watermark ahead by up to that much, so
  lower the limit if your producers' clocks are reliable. The first refusal of each partition is logged.
  The worker's own clock matters too: if it is more than the limit behind, every current event is
  refused and its offset committed, so keep it synchronised.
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
  partitions during the replay window, roughly matches per record x `snapshot_every_events` x owned
  partitions; a smaller LRU lets replayed duplicates through. `DedupSink` only covers in-process
  resets (a partition rebuilt after a failure); it does not cover a crash or a rebalance, where
  another process replays. Cross-process deduplication is the consumer's job, by the `match_id`
  key. Downstream consumers that need a stronger guarantee must deduplicate by `match_id`
  themselves; the Kafka alerts topic uses `match_id` as the message key.
- **Same-millisecond collision.** Ids need `event_id`; the worker always passes it. Without it (an
  embedded `Engine` call without `event_id`) distinct events of one partition in the same
  millisecond collide.
- **Processing-time match sets are not replay-deterministic** (see Watermarks): the replayed set of
  matches can differ from the original, only each match's id is stable.

## Checkpoint order

For each partition: **flush the sink, then save the snapshot, then commit the offset.**
`sink.flush()` (if the sink has one), `store.save(snapshot)` (which holds `next_offset`), then
`source.commit({tp: next_offset})` with the runtime's `next_offset`, never the source position.
Triggers: `snapshot_every_events` records (default 1000), `snapshot_every_ms` of clock time (default
5000) with unsaved work, revoke, `stop`. If the flush or the save fails the checkpoint is abandoned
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
compose file uses:

```
kafka-topics.sh --bootstrap-server HOST:PORT --create --topic patternstudio.state --partitions 6 --replication-factor 1 \
  --config cleanup.policy=compact --config segment.ms=600000 --config segment.bytes=67108864 --config min.cleanable.dirty.ratio=0.1
```

- **`cleanup.policy=compact` is required.** With `delete`, the state of a quiet partition disappears after the
  retention time.
- **Replication.** With several brokers use 3, with `min.insync.replicas=2`, as for the other topics. A lost
  state topic loses the open sequences and windows, not the events. Saves use transactions, so
  `transaction.state.log.replication.factor` of the brokers matters too.
- **Partitions.** Any number works; about as many as the events topic has keeps the search short. **Never add
  partitions while the topic holds state**: snapshots would be looked for in the wrong partition. Make a new
  topic instead, with every worker stopped.
- **Size.** Each save writes the whole state of a partition, compressed, and by default a busy partition is
  saved every 1000 events or 5 s. The segment settings make Kafka clean up soon. Watch
  `state_saved_bytes`; if it is too much, raise `--snapshot-every-events` and `--snapshot-every-ms`, which
  makes the replay after a crash longer.
- **Message size.** Snapshots are cut into parts of 500 000 bytes, so the default limit of the brokers is enough.
- Several groups can share one topic: the group is part of the key.
- **ACLs**, if the cluster has them: read, write and describe on the topic, and write and describe on the
  transactional ids that start with `<group>-state-`. The readers use consumer group names with the same prefix,
  but never join them. Brokers must be 2.5 or newer.

How a save works: the parts and the committed offset are **one transaction**, bound to the membership that the
worker had when it got its partitions. So a snapshot is there completely or not at all, and never without its
offset; the broker refuses the transaction of a worker that the group has replaced, even if that worker does not
know it yet. A new owner reads the topic backwards from its end until it finds the snapshot, so a
recent one is found at once.

If a worker dies in the middle of a save, the broker first has to end the open transaction. Partitions whose
snapshots are in the same partition of the state topic can only be restored after that: 15 s for the transaction, and up to 10 s until
the broker looks. Events wait meanwhile, nothing is lost, and the time does not count against `within_ms`.
`assign_failures` grows and the log says `unfinished save`.

## Rule hot deploy (compacted rules topic)

Rules live in a compacted topic (default `patternstudio.rules`, one partition recommended). Key =
`rule_id`, value = rule JSON (an IR v2 document with `ir_version` 2, or a v1 rule compiled by
`compile_v1`); an empty value is a delete tombstone. `kind` is required on every pattern node and
predicate of an IR v2 document (`"kind": "event"`, `"kind": "cmp"`, ...): a rule without it is rejected. Every worker reads the topic from the beginning
and applies upserts and deletes in order, so an update takes effect for the next event on every
partition. **No event is processed before the rule feed has caught up**; when it has, the rule set is
authoritative and rules restored from a snapshot that the feed does not know ("zombie" rules whose
tombstone was compacted away) are removed (`rules_reconciled`). This reconcile only happens when the
feed says its rule set is authoritative (`RuleFeed.authoritative()`, default true); a feed whose
topic is missing is not, so restored rules are kept (`rules_reconcile_skipped`, logged). Invalid messages are logged and
skipped (the previous version of the rule stays active); a rejected update is counted
(`rule_rejected`, see `Worker.rejected_rules()`).

**Version = the message offset** in the rules topic. A partition ignores an update older than the
version it has applied for that rule id, which makes replay idempotent. An update with a newer
version but **identical content** (a re-publish of the same rule) only bumps the version and keeps
the rule's open runs; changed content, or a delete followed by a re-add, resets the rule's state.
Deleted rule ids keep their version entry in the partition (and its snapshot) so a stale replay
cannot resurrect them; this table grows by one small entry per distinct rule id ever deleted. Consequently **after
recreating (or moving) the rules topic, whose offsets restart at 0, stop every worker, clear the
state (delete the files, or delete the state topic and create it again), and restart**; otherwise restored partitions ignore the re-published
rules. Partitions added to the rules topic later are not read (restart the workers). **If the rules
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
all three workers had the change 0.11 to 0.20 s after that.

**Has every worker got it?** `deployed` in the API means that Kafka has the change. The API and the console do
not know the workers, so they cannot tell more. The metrics can: compare `patternstudio_rules_position` of the
API (`GET /v2/metrics`) with `patternstudio_rule_feed_position` of each worker. A worker with the same number
or a higher one has read the change; `rules_rejected` above 0 means that it refused a rule, and its log says why.
This needs a rules topic with one partition. The worker's number is as old as its
last `--metrics-interval-ms` (5 s).

## Watermarks and timers

`WorkerConfig.watermark` is a policy prototype (a private deep copy per owned partition); after each
step (event time: after each record) a result greater than the partition's last watermark goes to `engine.on_watermark`, where
deadlines (absence, `within`) fire and state TTL eviction runs. It never moves backwards.

- **Processing time** (`ProcessingTimeWatermark`, the **default**): the watermark is the worker
  clock, at most once per `tick_ms` (1000). In detail:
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
    is saved every 5 s (`snapshot_every_ms`). One without, but with pending deadlines, is saved after 5 s, then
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
      lasts longer than `--snapshot-every-ms` (5 s), or than the first fetch above, the timers never advance
      and absences **never alert** until the crashes stop. A clean stop saves, so it does not count.
    - *A pause of less than 5 s* counts against `within_ms`; a longer one does not (see
      [A worker that stood still](#a-worker-that-stood-still)).
  - *Snapshots of older releases* do not hold their time. The downtime then counts against `within_ms`
    once, and the worker logs it. An older release refuses a snapshot with the new field as corrupt.

  v1 used the event's `timestamp` everywhere ([v1-compat-notes.md](v1-compat-notes.md), D8).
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
This applies to processing time; in event time there are no timers to stop, but the check of the ownership is the same.

Tested on the three brokers with `within_ms` 40 s: one worker blocked for 60 s, then the other paused for 60 s. Before
this check, 65 of 3 606 paid orders got an absence alert. With it, in two runs, none of 3 605 did, and all
911 unpaid orders were reported, at most 22 s late. The clock is only read between operations: a pause that
begins after the check and ends before the alert is sent is not noticed.

### State TTL

Without `--state-ttl-ms` a partition remembers every key for which a rule still holds something, for ever: a counting window
keeps the last events of a device that never comes back. In the 35 minute run above, a
worker grew by about 2 MB a minute, and one with a TTL of two minutes by 0.3 MB.

`--state-ttl-ms` removes the state of a rule for a key that had **no event for that long** (checked each second, by the
clock; in event time by the watermark). What it does to a rule:

- **Sequences and `all_of` with `within_ms`**, absences included, are not affected: open ones stay until their
  limit, however short the TTL is. A running cooldown stays too.
- **Windows** lose nothing if the TTL is **at least as long as the longest window** (or session gap). With a
  shorter one a count can start again from zero while its window is still open.
- **Sequences and `all_of` without `within_ms`** get the TTL as their limit: an `A` is forgotten when its key is quiet
  for that long, and a later `B` gives no alert. Give the rule a `within_ms` if it matters.

The compose file sets **one day** (86 400 000), because it cannot know your rules. That bounds the memory
only if a day of new keys fits: a small window took about 0.6 KB per key in Python objects, and a snapshot holds the same
keys. With many new keys a minute, lower it to a little more than your longest window. If no rule has windows longer
than an hour, or sequences without `within_ms`, an hour is right.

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
  `partition`, `offset` and `timestamp`. Create the topic first and restrict who reads it: it holds event data.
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
  operator can repair or delete the file; the partition processes nothing meanwhile. The Python API
  exposes this flag; the CLI has no option for it.
- **Rule errors** are isolated by the engine (`rule_errors`) and a slot that keeps failing is
  quarantined (`engine_quarantined_slots`).
- **`WorkerConfig.strict` is a test aid** (Python API only; the CLI has no option for it). It makes
  the engine raise on rule errors. Strict errors raised while firing deadlines (watermark advance)
  are not tied to a record, so they are never poisonable: the partition is reset and blocked with
  backoff until the rule is fixed or removed.
- **Sequence bounds.** One partition key of a rule holds at most 1000 open runs (the oldest are dropped,
  `engine_runs_evicted`), and one run of a sequence with an **unbounded** step (`"max": null`)
  binds at most `--max-run-events` events (default 200, or as many as its quantifiers name if that is
  more). A run that would bind one more is **dropped without a match**, counted in `engine_runs_capped`
  and `engine_rule_runs_capped{rule="..."}`, and logged with the rule's name (at most every ten minutes
  per rule). With `A, one or more B, C`, a C that comes after 250 B's is missed at the default. If that
  many events are normal, raise the option, or give the step a `max` that covers them: a sequence in
  which every step has a `max` is never cut (its maxima may add up to 1000; a rule with more is
  refused). A `within_ms` or an `until` helps only if it ends the sequence before it has that many events.
  The cost of long runs: with
  `skip: "no_skip"` a rule such as "one or more B" emits up to `max-run-events` alerts per event, each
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

Tested by pausing one of three brokers for 120 s, one run each unless noted, `within_ms` 40 s. The broker led a partition of the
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

`--producer-config` and `--consumer-config socket.timeout.ms=...` change the values;
`PATTERNSTUDIO_KAFKA_SOCKET_TIMEOUT_MS` and the configuration file change both. Raise the one of the consumer if a fetch needs
longer than 10 s on a slow connection.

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

## Rules over several topics

The worker keeps one engine per `(topic, partition)`, so **events of different topics never meet in one
rule**. A rule that needs them together would miss its matches, and "order without payment" would
alert although the payment arrived. The worker therefore rejects such a rule when it arrives, with the
reason in the log, `rule_rejected` and `Worker.rejected_rules()`; a previous version of it stays
active until the worker restarts. Rejected are rules in which a sequence, a window, an `all_of` or a cooldown

- covers streams that come from more than one topic (one stream fed by two topics counts), or
- covers a stream that this worker is fed and another one that it is not.

Branches of an `any_of` are independent, so each may use its own topic. A rule none of whose streams is
fed is accepted and does nothing here, since other workers may share the rules topic. The API is
stricter: it answers 409 `streams_not_joinable` for any sequence, window or `all_of` over several
streams, because no worker can run it.

To correlate two kinds of events, publish both to **one topic**, mapped to one stream, with the same
message key, and tell them apart by a field (`type == "order"`, `type == "payment"`). A topic has
exactly one stream, so a sequence whose steps name different streams (the `order_payment_join` template,
for example) only works in the embedded engine and must be rewritten that way for the workers.

## CLI

```
python -m patternstudio.runtime worker --bootstrap kafka:9092 \
    --events sensors=default --state-topic patternstudio.state \
    --event-time --max-out-of-orderness-ms 2000 --metrics-port 9100
```

Required: `--bootstrap`, `--events TOPIC=STREAM` (repeatable), and `--state-topic` or `--state-dir`
([Where the state lives](#where-the-state-lives)). A second
`--events` adds an independent topic, not a join (see
[Rules over several topics](#rules-over-several-topics)). Common options:
`--group` (default `patternstudio-worker`), `--rules-topic` (`patternstudio.rules`), `--alerts-topic`
(`patternstudio.alerts`), `--event-time`, `--max-out-of-orderness-ms`, `--idle-timeout-ms`, `--max-future-skew-ms` (3600000),
`--state-ttl-ms`, `--max-run-events` (200), `--snapshot-every-events` (1000), `--snapshot-every-ms` (5000), `--poll-max` (500),
`--metrics-port`/`--metrics-host` (127.0.0.1)/`--metrics-interval-ms`, `--rules-catchup-timeout-s`
(0 = wait forever), `--dead-letter-topic`, `--kafka-config-file`,
`--consumer-config`/`--rules-config`/`--producer-config KEY=VALUE` (extra
librdkafka properties of one client), `--log-level`. `--lateness-ms` is a deprecated alias of
`--max-out-of-orderness-ms`.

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

Variables win over the file, and the options of one client (`--consumer-config` and the like) win over both.
Values are never logged. If the Kafka client refuses an option, the error gives only its name. Do not put passwords in `--consumer-config`: arguments are
visible in the process list. OAuth works only with the methods that librdkafka runs by itself (`oidc`).

The lines that the Kafka library writes about connections go to the log (`patternstudio.kafka.client`), at
most one per minute of each kind and client, with the number of lines left out.

Startup: the metrics endpoint comes up first (`/healthz` is `503 starting` until the worker exists),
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
| 1 | runtime failure (fatal or unknown consumer error, rules topic or state topic missing or unavailable for 60 s, e.g. a misspelt `--rules-topic`) |
| 2 | invalid arguments |
| 3 | the `kafka` extra is missing (`pip install patternstudio[kafka]`) |
| 4 | fatal alerts producer error (`FatalSinkError`) |
| 5 | rule feed catch-up timeout (`--rules-catchup-timeout-s`) |

## Metrics

`GET /metrics` (Prometheus text 0.0.4) and `/healthz` on `--metrics-port`, refreshed every
`--metrics-interval-ms`. Counters are named `patternstudio_<name>_total`, gauges
`patternstudio_<name>`.

The endpoint has no authentication and listens on `127.0.0.1` unless `--metrics-host` says otherwise. In a
container that would hide it from everything outside: pass `--metrics-host 0.0.0.0` there, as the compose
file does, and restrict who can reach the port. It serves 16 connections at once, for about 15 s each at
most, and closes any further one.

- Counters: `records`, `events`, `matches`, `rule_updates`, `rule_rejected`, `rule_errors`,
  `rules_reconciled`, `dead_lettered`, `future_timestamps`, `dead_letter_failures`, `records_quarantined`, `unknown_topic`,
  `partitions_assigned`, `partitions_revoked`, `assign_failures`, `assign_existing`,
  `snapshots_restored`, `snapshot_corrupt`, `snapshot_rules_skipped`, `partition_resets`, `partition_backoffs`,
  `records_discarded`, `checkpoints`, `checkpoint_failures`, `checkpoint_skipped`, `commit_failures`,
  `watermarks`, `watermark_errors`, `semantics_mismatch`, `seek_gaps`, `seek_gaps_accepted`,
  `seek_pending_discards`, `rules_reconcile_skipped`, `metrics_publish_failures`, `metrics_publish_timeouts`,
  `stalls`.
- Gauges: `partitions_owned`, `partitions_pending`, `partitions_backing_off`, `rules`,
  `rules_rejected`, `engine_late_dropped`, `engine_rule_errors`, `engine_evicted_partitions`,
  `engine_quarantined_slots`, `engine_runs_evicted`, `engine_runs_capped`, `engine_rule_runs_capped` (label `rule`), `engine_state_size`, per
  partition `partition_next_offset` and `partition_lag` (labels `topic`, `partition`), `sink_*`, `rule_feed_*`, `source_*`, `state_*` and `dead_letter_*` from the components. With a state topic: `state_saves`,
  `state_save_failures`, `state_saved_bytes`, `state_loads`.
- **Alert on** (growth means something is wrong): `snapshot_corrupt` (open runs lost), `snapshot_rules_skipped`
  (a rule and its open runs left out), `stalls` (the worker stood still for seconds),
  `checkpoint_failures` and `commit_failures` (offsets do not advance, replay grows),
  `partition_resets` and `partition_backoffs` (a partition keeps failing), `records_quarantined`,
  `dead_letter_failures` and `dead_letter_undelivered` (skipped records were lost), `rule_errors` and `engine_quarantined_slots` (a
  rule is faulty), `assign_failures` (snapshot store unreachable), `rule_rejected`,
  `semantics_mismatch`, `future_timestamps` (a producer's clock is wrong), and a growing `partition_lag` (the worker falls behind).

## Docker compose

`docker-compose.runtime.yml`: single-broker Kafka (KRaft), topic creation (`patternstudio.events`
with 3 partitions or `PATTERNSTUDIO_EVENT_PARTITIONS`, `patternstudio.rules` compacted with 1,
`patternstudio.alerts` with 3, `patternstudio.dead-letter` with 1, `patternstudio.state` compacted with 6), two
workers, and the [`/v2` API](api.md) on port 8000. What Kafka holds, the state of the workers included, is in
the volume `kafka-data`. All ports are published on
`127.0.0.1` only, because the broker and the metrics have no authentication. The header of the file
says what to add before opening them. Without `PATTERNSTUDIO_API_TOKENS` in the environment the API
refuses everything but its health check and the files of the [web console](api.md#authentication), which is at
<http://127.0.0.1:8000/ui/>. Each service has a memory limit (`mem_limit`), the workers
can write only to `/tmp`, and the API to its volume and `/tmp`. The images are pinned by digest: update the digests to get
security fixes of the base images. The workers forget keys without events for a day ([State TTL](#state-ttl)).

```
docker compose -f docker-compose.runtime.yml up -d --build
# rules:  key = rule_id, value = rule JSON (empty value deletes the rule)
# events: topic patternstudio.events, stream "default"; key events by the rules' partition_by
# alerts: topic patternstudio.alerts, key = match_id
# metrics: http://127.0.0.1:9101/metrics and http://127.0.0.1:9102/metrics
```

**This stack ran end to end** (see "What is NOT verified" for the scope). The
integration test needs the broker: `docker compose -f docker-compose.runtime.yml up -d kafka kafka-init` and then
`PATTERNSTUDIO_KAFKA=127.0.0.1:29092 python -m pytest -m integration tests/integration`.

## Workers on several machines

The first machine runs the whole stack; each further machine runs only workers. They connect to Kafka on
the first machine, join the same group and get part of the partitions. Kafka brings them the rules, the events and
the state, so nothing else has to be shared. This replaces `docker-compose-master.yml` and
`docker-compose-slave.yml` of version 1.

Without these steps no port is open to other machines. With them, one is: 9094, with TLS and a password. The ports
without authentication (29092, the API, the metrics) stay on `127.0.0.1`.

**1. On the first machine.** Use its address as the others see it (IPv4, or a name that they can resolve):

```bash
export PATTERNSTUDIO_API_TOKENS=...                          # a long random token
export PATTERNSTUDIO_ADVERTISED_HOST=192.168.1.10
export PATTERNSTUDIO_BIND_ADDRESS=192.168.1.10               # listen on this address; default 127.0.0.1
export PATTERNSTUDIO_CLUSTER_PASSWORD=$(openssl rand -hex 24)  # letters and digits; keep it
export PATTERNSTUDIO_EVENT_PARTITIONS=12                     # at least one for each worker; before the first start
docker compose -f docker-compose.runtime.yml -f docker-compose.cluster.yml up -d --build
docker compose -f docker-compose.runtime.yml -f docker-compose.cluster.yml cp kafka:/certs/ca.pem ca.pem
```

The first start makes a certificate for that address. Without a password or an address the command stops.
Every later `docker compose` command for this stack needs both files and the same variables: put them in a
`.env` file, which git ignores.

**2. Copy** `ca.pem` (not secret) and the password (secret) to each other machine, where a copy of this
repository is. Put `ca.pem` next to the compose files.

**3. On each other machine:**

```bash
export PATTERNSTUDIO_BOOTSTRAP=192.168.1.10:9094
export PATTERNSTUDIO_CLUSTER_PASSWORD=...
docker compose -f docker-compose.worker.yml up -d --build --scale worker=2
```

**4. Check** on the first machine that all workers are in the group:

```
docker compose -f docker-compose.runtime.yml -f docker-compose.cluster.yml exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group patternstudio-worker --members
```

`HOST` shows the machines and `#PARTITIONS` the work of each one. On a worker machine, `docker compose -f
docker-compose.worker.yml ps` shows the ports of the metrics, from 9111, on `127.0.0.1` only.

- **To add or remove a machine**, start or stop its workers. Its partitions move with their state. A machine
  that dies is noticed after `session.timeout.ms` (10 s in these files).
- **More workers than partitions** of the events topic leave some idle. Decide the number of partitions before
  the first start: adding some later sends keys to other partitions, away from their state.
- **One broker.** If the first machine stops, everything waits until it is back. To survive that, use a Kafka cluster
  with three brokers, point `--bootstrap` of all workers and the API to it, and create the topics with
  replication 3. The compose files do not set that up.
- **Clocks.** Synchronise them (NTP); see "Hosts whose clocks disagree" above.
- **Trust.** The password gives full access to Kafka: rules, events, alerts and state. Give it only to machines that
  you control, let only them reach port 9094, and add ACLs if they must not trust each other.
- **Producers** on other machines use the same address, password and `ca.pem`.
- Use the same release and the same worker options everywhere, because a partition can move to any worker.

## Embedded use

The same core runs without Kafka: `MemoryBroker`, `MemorySource`, `MemoryRuleFeed`, `MemorySink`,
`MemorySnapshotStore`/`FileSnapshotStore` and `ManualClock` are the in-process implementations used by
the tests and the benchmark (`tests/benchmarks/runtime_bench.py`).

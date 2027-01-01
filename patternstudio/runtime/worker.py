"""The worker: runs one engine per assigned log partition with hot-deployed rules.

Each :meth:`Worker.step`:

1. polls the rule feed and applies every update, in feed order, to the worker's rule set
   **and** to every partition runtime, so an upsert/delete takes effect for the next event on
   all partitions (Plan 3 review focus 3); until the feed has caught up the step stops here;
2. retries the assignment of owned partitions whose (re)assignment failed;
3. polls the source (rebalance callbacks run inside the poll: an assigned partition gets a
   :class:`PartitionRuntime` restored from its snapshot, or a fresh one built from the full
   current rule set and versions, and the source is sought to its ``next_offset``; a revoked
   one is checkpointed, then dropped);
4. routes every record: ``record.topic`` maps to a stream name through
   :attr:`WorkerConfig.topics`, or is one of :attr:`WorkerConfig.shared_topics`, whose records
   name their stream (Shared topics, below; records of other topics are counted in
   ``metrics["unknown_topic"]`` and skipped), the value is decoded by :func:`decode_record`
   (a :class:`DecodeError` is counted in ``metrics["dead_lettered"]`` and handed to the
   optional dead-letter sink, see :mod:`patternstudio.runtime.deadletter`), and the event
   goes to the partition's engine with ``event_id = "<topic>:<partition>:<offset>"``;
   matches go to the sink in engine order. Every record, skipped or poisonous ones
   included, is consumed: the partition's ``next_offset`` moves past it. A partition
   reaching ``snapshot_every_events`` is checkpointed right after that record;
5. advances watermarks (below);
6. checkpoints the partitions whose ``snapshot_every_ms`` elapsed.

**Watermarks and timers.** ``WorkerConfig.watermark`` (default
:class:`~patternstudio.runtime.watermark.ProcessingTimeWatermark`, ``None`` disables
watermarks) is a prototype: each owned partition gets a private ``copy.deepcopy`` on
assignment, dropped on revoke and on a partition reset. An event-time policy is asked after every
record, before the checkpoint that may follow it: whether an event is late and when a deadline
fires depend only on the partition's records, never on ``poll_max`` or on where a restart resumed.
(With ``state_ttl_ms``, idle state is then evicted up to a tenth of the TTL later.) After every
step (also one that polled nothing) each runtime of a configured topic asks its policy
``advance(partition, event_ts, clock.now_ms())`` with the greatest event
timestamp the partition processed in that step (``None`` if none). A result strictly
greater than the partition's last watermark
(:attr:`PartitionRuntime.watermark`, restored from the snapshot) goes to
:meth:`PartitionRuntime.advance_watermark` (``engine.on_watermark``: deadlines fire, state TTL
eviction runs); anything else is ignored, so the watermark never moves backwards (a clock
jump back included). A policy that raises or returns something other than ``None`` or an
int64 is ignored for that step (``metrics["watermark_errors"]``; logged with traceback once per
partition and distinct failure, then only counted). Watermark matches go to the
sink in engine order like event matches (``metrics["matches"]``) and mark the partition
dirty: they are unsaved work, so the time-based checkpoint saves them (after the sink flush
that delivers them), and a failed flush resets the partition, whose replay from the last good
snapshot fires them again with the same ``match_id`` (ids derive from the bound events, never
from the watermark that fired them). A watermark that fires nothing does not dirty the
partition (an idle partition is not re-saved every tick; see Downtime for the exception). A sink
``emit`` failure on a watermark match resets the partition like a record failure.
``metrics["watermarks"]`` counts applied advances.

**Broker time.** The first record that carries the time at which the broker appended it
(``Record.append_time``, topic setting ``message.timestamp.type=LogAppendTime``) switches its
partition, for good: from then on the log says what time it is, and the same log gives the same
matches however it is read. Only the sequences that were open when the partition fell asleep still
depend on the clock of the worker once (:meth:`PartitionRuntime.enter_broker_time`): the downtime is
left out of their limits. After a crash the clock would say something else, so a
partition with open state, or with unsaved records from before, is saved right after the record that
switched it. If that save fails, the next one is made as usual, and a crash before it repeats the
switch. If already the flush of the sink before it fails, the partition is reset, as after any
failed flush, and its replay repeats the switch at once.

Each record with an append time, also one that is no event, first moves the partition to that time,
which fires what was due before it (:meth:`PartitionRuntime.advance_to`); then its event is
processed at that time. A time marker (``Record.is_time_marker``) does only the first. The clock of
the worker moves nothing any more: such a partition gets no watermark from the policy, never sleeps,
and is not saved while it is quiet. The next section and Downtime are about the other partitions.

So that an absence, or the close of a window that alerts at its close (``emit: on_close``, R8 of
3.0), alerts although no record comes, the worker writes a time marker to the partition when an
alert is due and nothing has passed that time, and reads it back
(:mod:`patternstudio.runtime.markers`); ``Engine.next_alert_deadline`` names both. It needs a
``marker_writer`` for that: **without one, the absences and window closes of a quiet partition in
broker time wait for its next record**, which is logged once. A
partition whose markers cannot be written for a minute is a trouble (:meth:`Worker.troubles`): its
absences come late, never wrong. ``metrics["time_markers_written"]`` and
``metrics["time_marker_errors"]`` count them.

A record without an append time then counts at the time that the partition has reached. If the topic
was set back, that time stands still, which is logged. The times that the clock of a broker went
back by more than 10 s are counted (``metrics["append_time_steps_back"]``), and one that lasts for
more than a minute is a trouble (:meth:`Worker.troubles`). With an event-time policy no partition
switches, markers are skipped, and an append time only counts for an event without a ``timestamp``.

**The time of an event.** Event-time rules see the decoded event timestamp. Processing-time rules
that keep state use one clock for everything: the worker's, read once for each event when it is
processed, and for their deadlines. Neither the event's timestamp nor the record's
(``Record.ts_ms``) matters, so a producer with a wrong clock cannot disturb them. Events that
waited in the log therefore count as happening when they are read, in a burst. With an event-time
policy (``EventTimeWatermark``) the event timestamps are the only time there is, for every rule.

**Downtime.** Time without a worker must not count against ``within_ms``, or an absence would alert
although the event that cancels it waits in the log. So a snapshot holds the wall time it was taken
at, and a partition restored from it sleeps: no watermark. It wakes
(:meth:`PartitionRuntime.start_timers`, which moves the open runs by the time since the snapshot)
when its first record arrives, or at the end of a step whose poll was not full (nothing else was
waiting to be read), or when it has slept for as long again as it was down: a worker that never
catches up must not hold back alerts for ever. If the clock is behind the snapshot's (another host,
or set back) the runs move back by the difference, so they keep the time they had left; the
watermark does not go back, so an absence alerts once the clock has also passed it. A real consumer
polls empty until its first fetch arrives, so while the log end read at the restore says that
records are waiting, or is unknown, the partition sleeps for at least ``FIRST_FETCH_MS`` unless its
first record arrives. After that the clock runs, so a run has the rest of its ``within_ms`` for its
events to be read. A partition rebuilt after a failure without having processed anything since its
snapshot continues from the failure instead of from the snapshot, which may be old. After a crash
nobody knows how long the worker lived on after its last snapshot, so that time counts as downtime
too and an absence alerts that much later. To keep it short, a quiet partition with pending
deadlines is saved again: ``snapshot_every_ms`` after its last save or restore, then after twice as
long each time, up to every ``QUIET_SAVE_MS``. So a worker that keeps crashing still gets to its
alerts, later, if it lives longer than ``snapshot_every_ms`` each time. With an event-time policy
nothing sleeps or moves.

**Stalls.** A worker can stand still for a while: its container is paused, its host sleeps, a sink
flush blocks. The broker may give its partitions to another worker meanwhile, and the clock has
jumped when it goes on, but the next poll need not report the loss. So the worker looks at the clock
between any two operations. If one took ``source.stall_ms`` or longer (optional attribute; a source
without it, such as ``MemorySource``, never stalls), then

* no event is processed, no deadline fires and nothing is saved until ``source.confirm_ownership()``
  returns true. Meanwhile the source is still polled, which delivers the loss, and the records it
  returns are put back with a seek (``metrics["records_discarded"]``);
* the stall is left out of the time limits like downtime (in broker time it does not count anyway):
  the partitions sleep since the moment the worker was last seen running, and wake by the rules
  above. The events of the stall are still to be fetched, so each partition waits for its first
  record, up to ``FIRST_FETCH_MS``.

``metrics["stalls"]`` counts them. Many slow events are no stall, however long the step takes.
Whatever the source, the watermark is never ahead of the clock before the last poll: later time says
nothing about events that arrived in it.

**Timestamps ahead of the clock.** An event whose time is more than
``WorkerConfig.max_future_skew_ms`` (default one hour, ``None``: no limit) ahead goes to the
dead-letter path instead of the engine (``metrics["future_timestamps"]``, also in
``metrics["dead_lettered"]``). Accepting it would move an event-time watermark ahead of every other
producer: all their events would be late, also after a restart, since the watermark is saved. Ahead
of what: of the largest append time read so far, so the answer is the same whenever the record is
read, an event without a ``timestamp`` is never refused, and a broker whose clock went back makes no
good event disappear. In broker time the snapshot holds that time. With an event-time policy nothing
saves it: after a restart or a move, a broker whose clock is behind by more than the limit makes
good events disappear until a record with a right append time is read. The same happens if its clock
is wrong from the first record on. The clock of the worker is no way out: an event from the future
that is read late enough would look good to it, and move the watermark ahead of the events after it.
A record without an append time is compared with the clock of the worker all the same: a replay long
after may accept what the first run refused, and a worker whose clock is behind by more than the
limit refuses good events.

**Shared topics.** The records of a topic of ``WorkerConfig.shared_topics`` name their stream in a
header (:func:`~patternstudio.runtime.streams.record_stream`), so one engine sees several streams
and its rules can join them. One that names no valid stream, or whose headers cannot be read, goes
to the dead-letter path. So does one that names a stream of ``WorkerConfig.topics``: that stream
belongs to another topic, and rules on it would silently see only a part of its events in each
engine. A topic of ``WorkerConfig.topics`` keeps its one stream whatever its records say; those that
name another one are counted (``metrics["foreign_stream_events"]``) and logged once per topic,
because a producer or the API then takes the topic for a shared one. A partition has one time for
all its streams: with an event-time policy, a stream whose timestamps are behind those of the others
is late.

The default stream of a shared topic may be a stream of ``WorkerConfig.topics`` too. Its records are
then accepted from both, with or without the name, and rules that keep state on it are rejected
(:mod:`patternstudio.runtime.topics`), so nothing is split.

**Routed topics** (R28). With ``routed`` (:class:`~patternstudio.runtime.topics.RoutedTopics`, the
option ``--routed-events``) the worker also reads the routed topics of the routes of the config
topic, as shared topics, into which the routers copy the events of the rules that need another key
or several topics. Each step first takes the routes and ``["meta"]`` of now: a routed topic that a
route names is joined, one whose route was removed is left (the source's optional
``subscribe(topics)``, which rebalances the group: the partitions of a topic that is left are
checkpointed on revoke, as always, and dropped). A rule that needs a route runs on the partitions of
its routed topic only, and every other rule on the partitions of the events topics only, so no event
counts twice, once in its source and once as a copy; a partition forgets a rule that runs
elsewhere, with its state (:meth:`PartitionRuntime.forget_rule`), also one of its snapshot. The
records of a routed topic name their stream, which may be one that ``WorkerConfig.topics`` feeds.
When ``["meta"]`` changes, every rule is placed again; a rule that no partition here can run then is
refused, and taken again if a later ``["meta"]`` allows it.

A routed partition runs on the time of the sources, not on its own append times
(:mod:`patternstudio.runtime.routed_order`): each copy names its source record (topic, partition,
offset, append time), and the routers write progress records that bound what each source partition
may still bring. The worker holds the copies of each routed partition and runs them in the order of
the sources (append time, topic, partition, offset) once every source partition of the routes is
past them; its time is then the least of those bounds, so an absence of a routed rule fires when the
sources say so, not when the router is quick, and neither a paused nor a restarted router reorders
anything. No time marker is written into a routed topic: the heartbeats of the routers move the time
of a quiet one. With an event-time policy the events keep their own times, and the idle timeout
of a routed partition counts on the time of its sources (the least bound) instead of the clock of
the worker: a quiet routed partition goes idle once the sources are past its last copy by the
timeout, and a router that stands still holds it back. A copy held longer than
``WorkerConfig.routed_max_wait_ms``, or beyond
``routed_max_held`` copies, is run anyway (``metrics["routed_forced"]``); a copy that comes after a
later one ran is run at once at the time reached (``metrics["routed_late"]``); both are logged once
per partition. A copy held for ``ROUTED_WARN_S`` gives the warning ``routed_waiting``. The
checkpoint of a routed partition keeps its order (the last copy run, the bounds) and commits the
offset of the oldest copy held, so a restart reads the held copies again and passes those that ran.

**Resent events** (R25). A record with the header ``patternstudio-event-id`` (the API writes
``<key>/<position>`` with an ``Idempotency-Key``, a producer may write any text unique per event) is
dropped before the engine when its id was seen in the same partition at most
``WorkerConfig.event_dedup_window_ms`` before, by the timestamps of the records in the log (the
append time of the broker, or the time of the producer in a topic without append times): a takeover
and a replay decide the same way as the first reading. A dropped record is consumed and counted
(``metrics["event_repeats_dropped"]``), its copy keeps the id in the window. An id is noted only
once the engine processed its event, so a record that went to the dead-letter path or failed is not
seen. A record without the header is never dropped, nor is one whose id has an empty key or one
longer than 128 characters (``metrics["event_ids_invalid"]``, logged once). The ids are in the
partition state (:class:`~patternstudio.runtime.partition.PartitionRuntime`, ``event_seen`` of its
snapshot). All partitions of the worker together keep at most ``WorkerConfig.event_dedup_max_keys``
different keys (:class:`~patternstudio.runtime.event_dedup.SharedKeys`: a key in several partitions
counts once): past that the key whose last copy was read longest ago is forgotten in all of them
(``metrics["event_dedup_keys_shed"]``), the first time with a warning in the log, and
:meth:`Worker.warnings` has ``event_dedup_shedding`` from then on.

A misspelled stream is a valid name that matches nothing. :attr:`Worker.stream_events` counts the
events of each stream, for at most ``MAX_STREAM_SERIES`` names and the rest under ``"other"``, and
``metrics["events_without_rule"]`` those that no enabled rule reads.

**Rule versions.** The worker mirrors :meth:`PartitionRuntime.apply_rule`: an update older
than the remembered version of its ``rule_id`` is ignored, and so is a same-version tombstone
or a same-version upsert after a tombstone. A same-version upsert replaces the rule (partition
runtimes keep the state when the rule is unchanged). Replaying a compacted feed from the
beginning therefore converges to the same rule set. An update with an invalid version (not an
int ``>= 0``) or a rule the engine cannot compile is rejected (``metrics["rule_rejected"]``)
and changes nothing. So is a rule that needs the events of several topics in one state, which no
engine here ever has (:mod:`patternstudio.runtime.topics`).

**Rule feed catch-up.** No event is read before the rule set is complete: until the feed is
caught up, :meth:`Worker.step` only polls the feed (and returns 0). A feed with the optional
``caught_up()`` method (``MemoryRuleFeed``: its read offset reached the end of the rules log)
is polled once per step until it reports true; a feed without it is polled (up to 100 times
per step) until a poll returns no update. At that moment the rule set is **authoritative**:
every partition runtime is reconciled with :meth:`PartitionRuntime.reconcile` and rules
restored from a snapshot that the feed does not know at all are removed ("zombie" rules whose
delete tombstone was dropped by log compaction; ``metrics["rules_reconciled"]``). Runtimes
restored later are reconciled the same way. A feed whose optional ``authoritative()``
returns false (``KafkaRuleFeed`` while its topic is missing) never removes restored rules:
the reconcile is skipped (``metrics["rules_reconcile_skipped"]``, logged).

**Checkpoints (at-least-once).** A partition of a configured topic is checkpointed after
``snapshot_every_events`` records since its last checkpoint attempt, when ``snapshot_every_ms``
of clock time passed since that attempt and records were processed since the last successful
checkpoint, on revoke, and on :meth:`Worker.stop` (and at the end of :meth:`Worker.run`). A snapshot
holds the whole state of its partition, so with much state it takes long: the first two triggers
wait until ``CKPT_SHARE`` times the time that the last snapshots of all partitions took has
passed (at most ``MAX_CKPT_PAUSE_MS``, or twice that time if it is longer), so that saving leaves
most of the time for events. After a crash more is replayed then. This is the processor time of
the thread to make and write the snapshot, without waiting for a broker: a broker that was away
for some seconds says nothing about the size of the state. ``metrics["checkpoint_ms"]`` counts it.
The order is fixed: (1) ``sink.flush()`` if the sink has one, (2) ``store.save`` of the partition
snapshot (which holds ``next_offset``), (3) ``source.commit({tp: next_offset})`` with the
runtime's ``next_offset`` (never the source position, which may be further ahead inside a
batch). A failing flush or save (any ``Exception``) abandons the checkpoint: nothing is
committed, ``metrics["checkpoint_failures"]`` counts it, the worker keeps running and retries
at the next trigger. A failing **flush** means some match emitted since the last good flush
may be lost (see the ``Sink`` contract), so the worker also calls the sink's optional
``on_flush_failed()`` and resets **every** partition processed since its last good
checkpoint (``metrics["partition_resets"]``): their replay from the last good snapshot
re-emits the lost matches, and no later commit can move past them. A failing commit
(``CommitFailedError`` after a revoke/fencing, or any other ``Exception``) is counted in
``metrics["commit_failures"]``: the saved snapshot is still the restore point. Partitions of
unconfigured topics, and partitions the source no longer reports as owned, are never saved
nor committed (``metrics["checkpoint_skipped"]``).

**Assignment and recovery.** On assignment the worker loads the partition's snapshot and
seeks the source to the restored ``next_offset`` (the store is the authority, even when that
is behind the committed offset); without a snapshot it starts a fresh runtime at the committed
offset (or 0) and seeks there. An exception from ``store.load`` (an ``OSError`` such as a
locked file) fails the assignment: the partition is **not** started empty, its records are
discarded until a retry at the start of each following step succeeds
(``metrics["assign_failures"]``). A corrupt snapshot (the store's ``corrupt_count`` grew, a
document for another ``(topic, partition)``, a document ``PartitionRuntime.restore`` rejects,
or a ``next_offset`` past the log end when the source has an ``end_offset(topic, partition)``
method returning an int ``>= 0``; a negative end, e.g. confluent's ``-1001``, means unknown)
is counted in ``metrics["snapshot_corrupt"]`` and logged. (A single rule that validation refuses by
now is no corruption: it is left out with its state, logged and counted in
``metrics["snapshot_rules_skipped"]``.) By default the partition restarts
from the committed offset with a fresh runtime: this **loses the open runs** of that
partition (the events before the committed offset are not replayed). With
``WorkerConfig.fail_on_corrupt_snapshot=True`` (fail closed) the assignment fails instead
(``metrics["assign_failures"]``) and is retried with backoff, so an operator can repair or
delete the snapshot; nothing is processed for that partition meanwhile. An assignment of a
partition that already has a runtime keeps that runtime (it holds the processed state) and
seeks the source to its ``next_offset`` (``metrics["assign_existing"]``). On revoke the
partition is checkpointed, then its runtime is dropped.

**Partition reset.** If processing a record raises (sink ``emit``, engine strict mode...),
the engine may have absorbed the record while ``next_offset`` did not move: the runtime is
inconsistent. It is dropped without checkpoint, rebuilt like an assignment (last good
snapshot, or committed offset) and the source is sought there
(``metrics["partition_resets"]``); the rest of that partition's records in the current batch
are discarded (``metrics["records_discarded"]``) since the source redelivers them. A failing
watermark advance (sink ``emit`` of a watermark match, strict engine) and a failing sink
flush (every dirty partition) reset partitions the same way.

**Backoff.** Each partition has **one** consecutive-failure count fed by every failure
source: record processing, watermark advance, sink flush and ``store.load`` on
(re)assignment. The first failure rebuilds (or retries) at once; the ``n``-th (``n >= 2``)
waits ``min(backoff_max_ms, backoff_base_ms * 2 ** (n - 2))`` of clock time
(``Clock.now_ms``) first (``metrics["partition_backoffs"]``; :meth:`Worker.backing_off`).
Meanwhile the partition has no runtime: its polled records are discarded and redelivered
after the rebuild's seek, and none of them counts in :meth:`Worker.step`'s return value, so
:meth:`Worker.run` sleeps instead of spinning. The count is cleared only by real progress
past the last failure: for a record failure, a record at or past the failing offset consumed
with all its matches emitted; for a watermark failure, a successful watermark advance; for a
flush failure, a successful checkpoint; for a load failure, a successful assignment. A
record failure alternating with a watermark failure therefore keeps growing the count.

**Poison records.** Only **engine** errors are poisonable (the engine raised while
evaluating the record: in practice ``WorkerConfig.strict``, since a lenient engine isolates
rule errors). A sink ``emit``/``flush`` failure is never poisonable: a sink outage blocks the
partition with backoff and every match is delivered once the sink recovers (nothing is
dead-lettered). A separate count tracks poisonable failures at the same offset; when it
reaches ``quarantine_after_resets`` (default 5; ``None`` disables) the record goes to the
dead-letter sink with reason ``"poison: <exception class>: <repr of the message>"``
(truncated to 500 characters, no newlines; ``metrics["records_quarantined"]`` and
``metrics["dead_lettered"]``), its offset is remembered and the partition is rebuilt at once;
the replay skips that offset like an undecodable record (consumed, ``next_offset`` moves past
it). Remembered offsets live in memory only (dropped once a checkpoint saved a
``next_offset`` past them, or when the partition is revoked): a restarted worker re-learns a
poison record (``quarantine_after_resets`` more failures).

**Fatal sink errors.** A :class:`~patternstudio.runtime.contracts.FatalSinkError` raised by
the sink's ``emit`` or ``flush`` is the one sink failure the worker does not absorb: it
propagates out of :meth:`Worker.step` (and :meth:`Worker.run`, which then does **not**
checkpoint). Nothing is saved or committed after it, so a restarted process replays from the
last good snapshots.

**Strict mode** (``WorkerConfig.strict``) is a **test aid** (not exposed by the CLI): engine
errors reach the worker as partition resets, then poison quarantine, instead of being counted
in ``metrics["rule_errors"]``. :meth:`Worker.step` never raises them. An engine error while
**firing deadlines** (a watermark advance) is not tied to a record, so it is never
poisonable: the partition is reset and blocked with backoff (``partition_backoffs``) for as
long as the error repeats.

**Zombie owners.** A member that lost a partition without noticing (no callback yet) may still
save its snapshot over the new owner's; its commit is fenced. The stale snapshot is
self-consistent (state and ``next_offset`` saved together), so it only causes replay.

**Run bounds** (R26, P13, P14). A repeating step without ``max`` holds at most the
``max_run_events`` that its rule states (1 000 by default); ``WorkerConfig.max_run_events_cap``
(``--max-run-events-cap``, 10 000) clamps a larger one, which is logged once per rule and bound. A
run that would hold more is dropped, as in 2.1, but reported: each overflow (a rule, a key and the
event that overflowed it) counts in :attr:`Worker.run_overflows` (the metric
``run_overflow{rule}``) and goes to the optional ``incident()`` of the dead-letter sink as
``{"kind": "overflow", "rule_id", "key", "ts_ms"}`` (:mod:`patternstudio.runtime.deadletter`; a
failing one is counted in ``dead_letter_failures``). An event read again after a takeover or a
reset overflows again and is written again; the readers of the topic count it once
(:class:`~patternstudio.api.incidents.IncidentReader`).

**State limit** (R30). ``WorkerConfig.max_state_bytes`` (``--max-state-bytes``; by default 60 % of
the memory limit of the container,
:func:`~patternstudio.runtime.process_memory.default_state_limit`, none without one) bounds the
estimated bytes of the engine state of all partitions together: one
:class:`~patternstudio.engine.engine.StateBudget` that every partition engine joins when it is
installed and leaves when it is dropped. Past the limit the keys updated longest ago go first, in
any partition: their open runs and windows are dropped. Each one counts in ``state_keys_shed{rule}``
and goes to the optional ``incident()`` of the dead-letter sink as ``{"kind": "state_shed",
"rule_id", "key", "ts_ms"}`` (at most 1 000 a minute, the rest count in
``state_shed_records_omitted``), the first shed is logged, and :meth:`Worker.warnings` has
``state_shedding`` for a minute after the last one. A partition that lost a key is saved again at
its next checkpoint, so the key is not restored: a later event of it starts afresh. A restored
partition counts its states from the oldest last event; it sheds at the next event if it went over.

**Dead letter.** ``dead_letter.put`` failures are counted (``metrics["dead_letter_failures"]``,
logged once per worker) and the record is still consumed: dead-letter loss is accepted rather
than blocking the partition. Without a dead-letter sink bad records are only counted. Its optional
``flush()`` is called at each checkpoint, before the offset is committed.

**Serving.** The optional ``serve()`` of the sink, of the dead-letter sink and of the snapshot
store, and that of the marker writer, is called once per step, so that a client library can report
errors and deliveries while there is nothing to send.

**Rule rejections.** The reason of the last rejected update of each rule id is kept
(:meth:`Worker.rejected_rules`, bounded) and logged; an accepted update of the id clears it.

**Pause while backing off.** If the source has the optional ``pause(topic, partition)`` /
``resume(topic, partition)`` methods, a partition is paused whenever it waits for a retry of
its assignment (failed assignment, delayed rebuild) and resumed once it is rebuilt or
released (revoke, no longer owned). Fetching nothing for it saves the discard-and-redeliver
work; a Kafka consumer keeps polling (and heartbeating) for its other partitions. Pause and
resume failures are only logged: the records of a partition without runtime are discarded
anyway.

**Seek gap detection.** A source may ignore or defer a seek (confluent-kafka rejects
``seek`` inside the assignment callback; a consumer may start fetching at the committed
offset before the seek applies). After every seek the worker made (assignment, rebuild,
re-announced assignment), the **first** record of that partition at or past the runtime's
``next_offset`` is checked: an offset strictly greater means records were skipped, so the
worker seeks again, discards the rest of the batch for that partition
(``metrics["seek_gaps"]``) and checks again. If the record right after that second seek is
again past ``next_offset`` (by the same or more), the gap is real (log compaction, a
transaction marker or retention removed the offsets): it is accepted
(``metrics["seek_gaps_accepted"]``, logged) and processing continues. Later gaps (compaction
in the middle of the log) are never checked. Records below ``next_offset`` are discarded as
already processed, as always, and leave the check armed. A gap is never accepted while the
source reports the partition's seek as still pending (optional
``source.seek_pending(topic, partition) -> bool``, e.g. a Kafka seek deferred after an
assignment-callback failure): such records are discarded
(``metrics["seek_pending_discards"]``) and the check stays armed, unchanged.

**Metrics.** ``worker.metrics`` is a plain dict of counters (``METRIC_NAMES``);
:meth:`patternstudio.runtime.metrics.Metrics.from_worker` exports them with the engine
aggregates and per-partition gauges (lag) as a snapshot or Prometheus text. Lag uses the
source's optional ``cached_end_offset`` (no network) when present, else ``end_offset``, and
:meth:`Worker.partition_lag` stops asking once ``WorkerConfig.metrics_lag_budget_ms`` of wall
time is spent (the remaining partitions are left out, ``metrics["metrics_publish_timeouts"]``),
so a publication cannot stall the worker on a slow broker. It reads worker
internals, so it must run on the worker's thread: :meth:`Worker.publish_metrics` renders the
Prometheus text there and stores it as an immutable ``str`` (:attr:`Worker.metrics_text`),
which another thread (an HTTP endpoint) may read at any time. With
``WorkerConfig.metrics_interval_ms`` set, :meth:`Worker.step` publishes at the end of a step
when that much clock time passed since the last publication (also while the rule feed has
not caught up).
"""

from __future__ import annotations

import copy
import logging
import math
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field, replace
from types import MappingProxyType
from typing import Any

from patternstudio.engine.engine import Engine, StateBudget
from patternstudio.engine.sequence import MAX_RUN_EVENTS_CAP
from patternstudio.ir.models import Rule
from patternstudio.ir.validate import run_bounds
from patternstudio.runtime.broker_time import STEP_BACK_LASTS_S, STEP_BACK_MS
from patternstudio.runtime.clock import Clock
from patternstudio.runtime.contracts import (
    FatalSinkError,
    Record,
    RuleFeed,
    RuleUpdate,
    Sink,
    Source,
    SourceError,
    TopicPartition,
    TransientSinkError,
)
from patternstudio.runtime.deadletter import DeadLetterSink, incident_record
from patternstudio.runtime.decode import (
    DEFAULT_MAX_FUTURE_SKEW_MS,
    DecodeError,
    check_future_skew,
    decode_record,
)
from patternstudio.runtime.event_dedup import (
    DEFAULT_WINDOW_MS,
    EVENT_ID_HEADER,
    MAX_KEY_CHARS,
    MAX_KEYS,
    ROUTE_ID_PREFIX,
    EventId,
    SharedKeys,
    read_event_id,
)
from patternstudio.runtime.health import STATE_SHEDDING_WARNING
from patternstudio.runtime.markers import Markers, MarkerWriter
from patternstudio.runtime.partition import PartitionRuntime, is_watermark
from patternstudio.runtime.routed_order import DEFAULT_MAX_HELD, DEFAULT_MAX_WAIT_S, RoutedOrder
from patternstudio.runtime.snapshot import SnapshotStore
from patternstudio.runtime.streams import (
    STREAM_HEADER,
    STREAM_NAME_RE,
    SharedTopic,
    record_stream,
)
from patternstudio.runtime.topics import RoutedTopics, split_reason
from patternstudio.runtime.watermark import ProcessingTimeWatermark, WatermarkPolicy

logger = logging.getLogger(__name__)

METRIC_NAMES = (
    "records",
    "events",
    "matches",
    "rule_updates",
    "rule_rejected",
    "rule_errors",
    "rules_reconciled",
    "rules_reconcile_skipped",
    "dead_lettered",
    "future_timestamps",
    "unknown_topic",
    "partitions_assigned",
    "partitions_revoked",
    "assign_failures",
    "assign_existing",
    "snapshots_restored",
    "snapshot_corrupt",
    "snapshot_rules_skipped",
    "partition_resets",
    "records_discarded",
    "checkpoints",
    "checkpoint_ms",
    "checkpoint_failures",
    "checkpoint_skipped",
    "commit_failures",
    "watermarks",
    "watermark_errors",
    "semantics_mismatch",
    "dead_letter_failures",
    "records_quarantined",
    "partition_backoffs",
    "seek_gaps",
    "seek_gaps_accepted",
    "seek_pending_discards",
    "metrics_publish_failures",
    "metrics_publish_timeouts",
    "stalls",
    "append_time_steps_back",
    "time_markers_written",
    "time_marker_errors",
    "events_without_rule",
    "foreign_stream_events",
    "event_repeats_dropped",
    "event_dedup_keys_shed",
    "event_ids_invalid",
    "routed_forced",
    "routed_late",
    "routed_without_source",
)
"""Counters every worker's ``metrics`` holds (starting at 0)."""

ROUTED_WARN_S = 60.0
"""A copy of a routed partition held back for longer gives the warning ``routed_waiting``."""

MAX_STREAM_SERIES = 100
"""Streams that :attr:`Worker.stream_events` counts by name."""

OTHER_STREAMS = "other"
"""Where it counts the rest, and a stream of that name."""

_MAX_LOGGED_WM_ERRORS = 16
"""Distinct watermark failures logged (with traceback) per partition; the rest are counted."""

_MAX_REJECTED = 1024
"""Rule ids whose last rejection reason is kept (oldest forgotten first)."""

_MAX_REASON = 500
"""Longest dead-letter reason / rejection reason kept."""

_MAX_MISMATCH_WARNED = 10_000

_MAX_OVERFLOW_SERIES = 1024
"""Rules whose overflows :attr:`Worker.run_overflows` counts by id (the oldest is forgotten)."""

_MAX_CLAMPS_LOGGED = 1024
"""Rule bounds remembered as logged because the cap clamps them."""
"""Rule ids remembered as already warned about a semantics mismatch."""


@dataclass
class _Failures:
    """Failure history of a partition (see the module doc, Backoff and Poison records).

    ``count``: consecutive failures of any source (drives the backoff); ``kind`` (``record``,
    ``watermark``, ``flush`` or ``load``) and ``offset`` (record kind) say what progress
    clears it. ``poison_offset`` / ``poison_count``: consecutive poisonable (engine) failures
    at that offset."""

    count: int = 0
    kind: str = ""
    offset: int | None = None
    poison_offset: int | None = None
    poison_count: int = 0


CKPT_SHARE = 10
"""Of the time of the worker, at most about one part in this many goes to saving state."""

MAX_CKPT_PAUSE_MS = 30_000
"""But a partition with new records is saved at least this often, unless saving everything takes
more than half of it: then half of the time goes to saving. A replay reads what came in that
time in a burst, and in processing time it can then alert falsely, so this is short. It is reached
when saving everything once takes 3 s, which is about what fits in 512 MB on a fast computer."""

QUIET_SAVE_MS = 60_000
"""Longest time between two saves of a partition without new records and a pending deadline."""


FIRST_FETCH_MS = 10_000
"""How long a restored partition with records waiting in the log waits for the first of them."""


class _RulesBehind(Exception):
    """The former owner of a partition had read more rule changes than this worker has."""


class RulesTopicRecreatedError(SourceError):
    """The saved state belongs to another rules topic."""


class _CorruptSnapshot(Exception):
    """A corrupt snapshot with ``fail_on_corrupt_snapshot``: fails the assignment."""


_MAX_FEED_POLLS = 100
"""Polls per step of a feed without ``caught_up()`` while waiting for an empty poll."""


def _positive_int(name: str, value: Any) -> None:
    if type(value) is not int or value <= 0:
        raise ValueError(f"{name} must be a positive int, got {value!r}")


@dataclass(frozen=True, eq=False)  # identity eq/hash: ``topics`` is an unhashable mapping
class WorkerConfig:
    """Static configuration of a :class:`Worker`.

    ``strict`` builds every partition engine with ``Engine(strict=True)``: a **test aid** (not
    a CLI option). Rule errors raise, reset the partition and end up quarantined as poison;
    errors while firing deadlines are never poisonable and block the partition with backoff
    for as long as they repeat. ``quarantine_after_resets`` (positive int or ``None``),
    ``backoff_base_ms`` and ``backoff_max_ms`` (positive ints, ``base <= max``) drive the backoff
    and poison quarantine of the module doc. ``fail_on_corrupt_snapshot`` fails the assignment of a
    partition whose snapshot is corrupt instead of restarting it fresh (fail closed).

    ``topics`` maps each consumed topic to the engine stream its events belong to.
    ``shared_topics`` are the topics that hold many streams, and how their records name them; none
    of them may be in ``topics`` too. Every topic is matched on its own: rules that correlate
    several topics are rejected, those over several streams of one shared topic are not.
    ``metrics_interval_ms`` (positive int or ``None``, the default: never) makes
    :meth:`Worker.step` publish the metrics text at most that often (see the module doc).
    ``state_ttl_ms`` and ``max_run_events_cap`` (positive int: the ``max_run_events`` of a rule
    is clamped to it, see the module doc, Run bounds) are passed to every partition engine.
    ``max_future_skew_ms`` (int ``>= 0`` or ``None``) is how far ahead an event may be before it
    is dead-lettered (see the module doc).
    ``event_dedup_window_ms`` and ``event_dedup_max_keys`` (positive ints) are the window of
    resent events and the most keys of them that the worker keeps over all its partitions (module
    doc, Resent events).
    ``snapshot_every_events`` / ``snapshot_every_ms`` (checkpoint cadence, Task 4) and ``poll_max``
    (records per poll) are positive ints. ``watermark`` is the watermark policy prototype
    (default: a fresh
    ``ProcessingTimeWatermark()`` per config, i.e. the clock once a second); ``None`` disables
    watermarks (no deadline ever fires, no TTL eviction). It must have an ``advance`` method
    and be deep-copyable (one copy per owned partition; checked here, ``TypeError``).

    The processing-time default is **unsafe for event-time rules** (``time_semantics=
    "event"``: events older than the clock minus the allowed lateness are dropped as late, and
    deadlines fire by wall clock; the worker warns and counts ``metrics["semantics_mismatch"]``
    once per such rule) and its match **sets are not replay-deterministic** (they
    depend on when the events were read; only each match's ``match_id`` is stable). Use
    ``EventTimeWatermark`` for event-time rules and when replays must give the same matches.
    """

    topics: Mapping[str, str]
    state_ttl_ms: int | None = None
    snapshot_every_events: int = 1000
    snapshot_every_ms: int = 5000
    poll_max: int = 500
    watermark: WatermarkPolicy | None = field(default_factory=ProcessingTimeWatermark)
    strict: bool = False
    quarantine_after_resets: int | None = 5
    backoff_base_ms: int = 100
    backoff_max_ms: int = 30_000
    fail_on_corrupt_snapshot: bool = False
    metrics_interval_ms: int | None = None
    metrics_lag_budget_ms: int = 2000
    max_future_skew_ms: int | None = DEFAULT_MAX_FUTURE_SKEW_MS
    max_run_events_cap: int = MAX_RUN_EVENTS_CAP
    shared_topics: Mapping[str, SharedTopic] = field(default_factory=dict)
    event_dedup_window_ms: int = DEFAULT_WINDOW_MS
    event_dedup_max_keys: int = MAX_KEYS
    routed_max_wait_ms: int = round(DEFAULT_MAX_WAIT_S * 1000)
    routed_max_held: int = DEFAULT_MAX_HELD
    max_state_bytes: int | None = None

    @property
    def events_topics(self) -> tuple[str, ...]:
        """Every topic that the worker consumes."""
        return (*self.topics, *self.shared_topics)

    def __post_init__(self) -> None:
        if not isinstance(self.topics, Mapping):
            raise TypeError(f"topics must be a mapping, got {type(self.topics).__name__}")
        topics = dict(self.topics)
        for topic, stream in topics.items():
            if not isinstance(topic, str) or not topic:
                raise ValueError(f"topic names must be non-empty str, got {topic!r}")
            if not isinstance(stream, str) or not stream:
                raise ValueError(f"stream of topic {topic!r} must be a non-empty str")
        if not isinstance(self.shared_topics, Mapping):
            raise TypeError(
                f"shared_topics must be a mapping, got {type(self.shared_topics).__name__}"
            )
        shared_topics = dict(self.shared_topics)
        for topic, shared in shared_topics.items():
            if not isinstance(topic, str) or not topic:
                raise ValueError(f"shared topic names must be non-empty str, got {topic!r}")
            if not isinstance(shared, SharedTopic):
                raise TypeError(
                    f"shared topic {topic!r} needs a SharedTopic, got {type(shared).__name__}"
                )
            if topic in topics:
                raise ValueError(
                    f"topic {topic!r} cannot be a shared topic and a topic of one stream"
                )
        if self.state_ttl_ms is not None:
            _positive_int("state_ttl_ms", self.state_ttl_ms)
        _positive_int("snapshot_every_events", self.snapshot_every_events)
        _positive_int("snapshot_every_ms", self.snapshot_every_ms)
        _positive_int("poll_max", self.poll_max)
        _positive_int("max_run_events_cap", self.max_run_events_cap)
        _positive_int("event_dedup_window_ms", self.event_dedup_window_ms)
        _positive_int("event_dedup_max_keys", self.event_dedup_max_keys)
        _positive_int("routed_max_wait_ms", self.routed_max_wait_ms)
        _positive_int("routed_max_held", self.routed_max_held)
        if self.max_state_bytes is not None:
            _positive_int("max_state_bytes", self.max_state_bytes)
        skew = self.max_future_skew_ms
        if skew is not None and (type(skew) is not int or skew < 0):
            raise ValueError(f"max_future_skew_ms must be None or an int >= 0, got {skew!r}")
        for flag in ("strict", "fail_on_corrupt_snapshot"):
            value = getattr(self, flag)
            if not isinstance(value, bool):
                raise TypeError(f"{flag} must be a bool, got {type(value).__name__}")
        if self.quarantine_after_resets is not None:
            _positive_int("quarantine_after_resets", self.quarantine_after_resets)
        _positive_int("backoff_base_ms", self.backoff_base_ms)
        _positive_int("backoff_max_ms", self.backoff_max_ms)
        if self.metrics_interval_ms is not None:
            _positive_int("metrics_interval_ms", self.metrics_interval_ms)
        _positive_int("metrics_lag_budget_ms", self.metrics_lag_budget_ms)
        if self.backoff_max_ms < self.backoff_base_ms:
            raise ValueError(
                f"backoff_max_ms ({self.backoff_max_ms}) must be >= backoff_base_ms "
                f"({self.backoff_base_ms})"
            )
        if self.watermark is not None:
            if not callable(getattr(self.watermark, "advance", None)):
                raise TypeError(
                    "watermark must be None or a WatermarkPolicy, "
                    f"got {type(self.watermark).__name__}"
                )
            try:  # the worker deep-copies it per partition: fail here, not on assignment
                copy.deepcopy(self.watermark)
            except Exception as exc:
                raise TypeError(
                    f"watermark policy {type(self.watermark).__name__} cannot be deep-copied: "
                    f"{type(exc).__name__}: {exc}"
                ) from exc
        # private copies: mutating the caller's mapping later does not reroute topics
        object.__setattr__(self, "topics", MappingProxyType(topics))
        object.__setattr__(self, "shared_topics", MappingProxyType(shared_topics))


class Worker:
    """Consumes ``source``, runs one engine per assigned partition, emits matches to ``sink``.

    ``store`` holds the partition snapshots, ``clock`` drives the time-based checkpoint
    cadence (and the timers of Task 5). Rebalance callbacks are registered on ``source`` here;
    partitions already assigned get a runtime now (restored before the rule feed is polled,
    they are reconciled once it has caught up). See the module doc for checkpoints, recovery
    and partition resets. ``beat`` is called between any two calls that may wait: a sign of life
    for :class:`~patternstudio.runtime.watchdog.Watchdog`. ``marker_writer`` writes the time markers
    (module doc, Broker time); closing it is the caller's job. It is not used with an event-time
    policy or without watermarks.
    """

    def __init__(
        self,
        source: Source,
        rule_feed: RuleFeed,
        sink: Sink,
        store: SnapshotStore,
        clock: Clock,
        config: WorkerConfig,
        dead_letter: DeadLetterSink | None = None,
        *,
        beat: Callable[[], None] | None = None,
        marker_writer: MarkerWriter | None = None,
        routed: RoutedTopics | None = None,
    ) -> None:
        self.source = source
        self.rule_feed = rule_feed
        self.sink = sink
        self.store = store
        self.clock = clock
        self.config = config
        self.dead_letter = dead_letter
        self.metrics: dict[str, int] = dict.fromkeys(METRIC_NAMES, 0)
        # for the metrics only: what the start check found, None if it is not known
        self.topics_not_durable: int | None = None
        # every topic that the worker reads or has read: the routed topics join them
        self._events_topics = set(config.events_topics)
        self._shared_topics = dict(config.shared_topics)
        self._topic_of = {stream: topic for topic, stream in config.topics.items()}
        # routed rules (module doc, Routed topics)
        self._routed = routed
        self._routed_topics: set[str] = set()  # ever joined
        self._joined: frozenset[str] = frozenset()  # read now
        self._homes: dict[str, str] = {}  # rule id -> routed topic, of the routed rules
        self._held: dict[str, RuleUpdate] = {}  # refused for their topics, until meta changes
        self._routed_warning: str | None = None  # for any thread
        if routed is not None:
            routed.refresh()
            self._join(routed.topics)  # the caller subscribed the source to them already
        self._stream_events: dict[str, int] = {}  # at most MAX_STREAM_SERIES names
        self._run_overflows: dict[str, int] = {}  # by rule id, at most _MAX_OVERFLOW_SERIES
        self._clamps_logged: dict[tuple[str, int], None] = {}  # (rule id, bound), ordered set
        self._other_stream_events = 0
        self._foreign_logged: set[str] = set()  # topics
        self._rules: dict[str, Rule] = {}
        self._versions: dict[str, int] = {}
        self._rules_ready = False
        # partitions whose former owner knew newer rule changes, and the last of them
        self._rules_wait: dict[TopicPartition, int] = {}
        self._fatal: SourceError | None = None  # raised by the next step
        # partitions with failures: when they began, the last one, how long after it they are
        # over, and why (:meth:`troubles`)
        self._episodes: dict[TopicPartition, tuple[int, int, int, str]] = {}
        self._beat: Callable[[], None] = beat or (lambda: None)
        self._runtimes: dict[TopicPartition, PartitionRuntime] = {}
        self._rule_errors_seen: dict[TopicPartition, int] = {}
        self._pending: set[TopicPartition] = set()  # owned, runtime missing: retried each step
        self._since: dict[TopicPartition, int] = {}  # records since the last checkpoint attempt
        self._last_ckpt_ms: dict[TopicPartition, int] = {}  # clock of that attempt
        self._ckpt_took: dict[TopicPartition, int] = {}  # ms of work of the last good one
        self._quiet_ms: dict[TopicPartition, int] = {}  # wait before the next quiet save
        self._dirty: set[TopicPartition] = set()  # records since the last successful save
        self._skip: set[TopicPartition] = set()  # reset/sought during the current batch
        self._wm_policies: dict[TopicPartition, WatermarkPolicy] = {}  # private copies
        self._step_max_ts: dict[TopicPartition, int] = {}  # greatest event ts of this step
        # partitions asleep since a restore (module doc, Downtime): clock of the restore
        self._asleep: dict[TopicPartition, int] = {}
        self._waiting: set[TopicPartition] = set()  # restored before the (known) end of their log
        # of a partition dropped after a failure: its next_offset, and when its timers stopped
        self._stopped: dict[TopicPartition, tuple[int, int]] = {}
        # partitions whose last record had no append time (not with an event-time policy)
        self._create_time: set[TopicPartition] = set()
        # the largest append time read, with an event-time policy (else the partition knows it).
        # Not saved, but kept when a partition is reset
        self._newest_append: dict[TopicPartition, int] = {}
        # partitions whose broker clock went back: for how many s that is known, and by how many ms
        self._clock_back: dict[TopicPartition, tuple[float, int]] = {}
        self._save_switch: set[TopicPartition] = set()  # to be saved after the current record
        self._no_save_time_logged = False
        self._wm_errors_logged: dict[TopicPartition, set[str]] = {}  # rate-limited logging
        # event-time rules under processing time (bounded, oldest forgotten first)
        self._mismatch_warned: dict[str, None] = {}
        self._failures: dict[TopicPartition, _Failures] = {}  # survive resets, not revokes
        self._retry_at: dict[TopicPartition, int] = {}  # pending: clock time of the next try
        self._poison: dict[TopicPartition, set[int]] = {}  # quarantined offsets (in memory)
        self._lost: set[TopicPartition] = set()  # checkpoint skipped: no longer owned
        self._rejected: dict[str, str] = {}  # rule_id -> last rejection reason (bounded)
        self._dl_failure_logged = False
        self._skips_logged: set[tuple[TopicPartition, str]] = set()  # what was logged once
        self._paused: set[TopicPartition] = set()  # paused on the source while pending
        # partitions sought by the worker whose first record at/after next_offset is checked;
        # value: whether the worker already re-sought it because of a gap
        self._seek_check: dict[TopicPartition, bool] = {}
        # the policy follows event timestamps: they are the time of every rule, and the
        # watermark moves after every record
        self._event_time = getattr(config.watermark, "event_time", False) is True
        self._metrics_text = ""
        self._cpu: Callable[[], float] = time.thread_time  # what saving the state costs
        self._monotonic: Callable[[], float] = time.monotonic  # lag time budget (wall time)
        self._metrics_published_ms: int | None = None
        self._marker_writer = marker_writer
        self._markers: Markers | None = None
        needs_markers = config.watermark is not None and not self._event_time
        self._no_marker_writer = needs_markers and marker_writer is None  # not warned yet
        if marker_writer is not None and needs_markers:
            self._markers = Markers(marker_writer, clock.now_ms, lambda: self._monotonic())
        # stalls (module doc); without a limit the clock is never found to have jumped
        self._stall_ms: float = getattr(source, "stall_ms", None) or math.inf
        self._seen_ms: int | None = None  # the clock when the worker was last seen running
        self._unconfirmed = False  # stalled, and the source has not confirmed the ownership since
        # one bound on the keys of resent events over the partitions (module doc, Resent events)
        self._event_keys = SharedKeys(config.event_dedup_max_keys)
        self._invalid_id_logged = False
        # one bound on the engine state over the partitions (module doc, State limit)
        self._state_budget = StateBudget(
            config.max_state_bytes, monotonic=lambda: self._monotonic()
        )
        self._shed_logged = False
        self._shed_reported = 0  # ``keys_shed`` of the budget when they were last reported
        source.on_rebalance(self._on_revoked, self._on_assigned)
        self._on_assigned(source.assign())

    # -- state views ------------------------------------------------------------------------

    @property
    def rules(self) -> dict[str, Rule]:
        """Copy of the current rule set (``rule_id -> Rule``), tombstoned ids excluded."""
        return dict(self._rules)

    @property
    def rules_version(self) -> dict[str, int]:
        """Copy of ``rule_id -> version of the last accepted update`` (tombstones included)."""
        return dict(self._versions)

    @property
    def rules_ready(self) -> bool:
        """True once the rule feed has caught up (events are processed from then on)."""
        return self._rules_ready

    @property
    def partition_runtimes(self) -> Mapping[TopicPartition, PartitionRuntime]:
        """Read-only view of the runtimes of the currently owned partitions."""
        return MappingProxyType(self._runtimes)

    def rejected_rules(self) -> dict[str, str]:
        """Copy of ``rule_id -> reason`` of the last rejected update of each rule id (ids
        accepted since are absent; at most ``_MAX_REJECTED`` most recent)."""
        return dict(self._rejected)

    def pending_partitions(self) -> set[TopicPartition]:
        """Owned partitions without runtime (failed assignment, or backing off)."""
        return set(self._pending)

    @property
    def state_budget(self) -> StateBudget:
        """The bound on the engine state of all partitions (module doc, State limit)."""
        return self._state_budget

    @property
    def run_overflows(self) -> dict[str, int]:
        """``rule id -> overflows`` since the start of the worker (module doc, Run bounds)."""
        return dict(self._run_overflows)

    @property
    def stream_events(self) -> dict[str, int]:
        """``stream -> events`` offered to the engines; ``OTHER_STREAMS`` holds the streams after
        the first ``MAX_STREAM_SERIES`` (module doc, Shared topics)."""
        out = dict(self._stream_events)
        if self._other_stream_events:
            out[OTHER_STREAMS] = self._other_stream_events
        return out

    def create_time_partitions(self) -> set[TopicPartition]:
        """Partitions whose last record had no append time, so that it did not say what time it is.
        Empty with an event-time policy, where that does not matter."""
        return set(self._create_time)

    def broker_clock_difference_ms(self) -> int | None:
        """The clock of the broker minus that of the worker, the largest over the partitions;
        ``None`` while it is not known, and always without time markers."""
        return None if self._markers is None else self._markers.difference_ms()

    def backing_off(self) -> dict[TopicPartition, int]:
        """``partition -> ms`` of clock time left before its delayed rebuild."""
        now = self.clock.now_ms()
        return {
            tp: at - now
            for tp, at in sorted(self._retry_at.items())
            if tp in self._pending and at > now
        }

    def partition_lag(self) -> dict[TopicPartition, int]:
        """``partition -> log end offset - next offset`` for the owned partitions: the
        runtime's ``next_offset``, or for a partition without runtime (failed assignment,
        backoff) the committed offset (0 if none). Uses the source's ``cached_end_offset``
        if it has one, else ``end_offset``; empty when it has neither. Stops after
        ``metrics_lag_budget_ms`` of wall time (see the module doc); a partition whose
        ``end_offset`` raises or is not an int ``>= 0`` (unknown) is left out."""
        end_offset = getattr(self.source, "cached_end_offset", None)
        if not callable(end_offset):
            end_offset = getattr(self.source, "end_offset", None)
        if not callable(end_offset):
            return {}
        out: dict[TopicPartition, int] = {}
        budget_s = self.config.metrics_lag_budget_ms / 1000.0
        start = self._monotonic()
        for tp in sorted(set(self._runtimes) | self._pending):
            if self._monotonic() - start > budget_s:
                self.metrics["metrics_publish_timeouts"] += 1
                logger.warning("partition lag: time budget exhausted; %s and later left out", tp)
                break
            try:
                end = end_offset(*tp)
                rt = self._runtimes.get(tp)
                if rt is not None:
                    position = rt.next_offset
                else:
                    committed = self.source.committed(*tp)
                    position = committed if type(committed) is int else 0
            except Exception:
                logger.debug("lag of %s unavailable", tp, exc_info=True)
                continue
            if type(end) is int and end >= 0:
                out[tp] = max(0, end - position)
        return out

    # -- rebalance --------------------------------------------------------------------------

    def _on_assigned(self, tps: set[TopicPartition]) -> None:
        for tp in sorted(tps):
            self._assign(tp)

    def _on_revoked(self, tps: set[TopicPartition]) -> None:
        for tp in sorted(tps):
            self._revoke(tp)

    def _assign(self, tp: TopicPartition) -> PartitionRuntime | None:
        """Handle the assignment of ``tp``: keep an existing runtime, else build one."""
        self.metrics["partitions_assigned"] += 1
        rt = self._runtimes.get(tp)
        if rt is None:
            return self._install(tp)
        # already owned (a source re-announcing it): the runtime holds the processed state,
        # so keep it and make the source resume right after it
        self.metrics["assign_existing"] += 1
        logger.warning("partition %s assigned again; keeping its runtime", tp)
        try:
            self.source.seek(rt.topic, rt.partition, rt.next_offset)
        except Exception:
            logger.exception("seek of re-assigned partition %s failed", tp)
            self._drop(tp)
            self._pending.add(tp)
            self.metrics["assign_failures"] += 1
            return None
        self._seek_check[tp] = False
        return rt

    def _install(self, tp: TopicPartition) -> PartitionRuntime | None:
        """Build the runtime of ``tp`` (snapshot or committed offset), seek, register it.

        On failure (store or source error) the partition stays without runtime and is
        retried at the next step; ``None`` is returned. An error with a ``retry_ms`` says itself
        when to try again.
        """
        self._beat()
        try:
            # fresh policy state for every (re)assignment, copied before anything is
            # registered: a failing copy fails the assignment, never leaves a runtime
            # without its policy
            policy = None
            if self.config.watermark is not None:
                policy = copy.deepcopy(self.config.watermark)
            rt = self._load_runtime(tp)
            self._resume(tp)  # before the seek: a paused partition must fetch from there
            self.source.seek(rt.topic, rt.partition, rt.next_offset)
        except _RulesBehind as exc:
            logger.info("partition %s waits: %s", tp, exc)
            self._trouble(tp, str(exc))
            self._pending.add(tp)
            self._retry_at.pop(tp, None)
            self._pause(tp)
            return None
        except RulesTopicRecreatedError as exc:  # this may run in a callback of the client
            self._fatal = exc
            self._pending.add(tp)
            self._pause(tp)
            return None
        except Exception as exc:
            self._trouble(tp, f"it cannot be taken over: {exc}")
            n = self._note_failure(tp, "load").count
            delay = getattr(exc, "retry_ms", None) or self._backoff_ms(n)
            logger.exception(
                "assignment of partition %s failed (%d in a row); retrying in %d ms", tp, n, delay
            )
            self._pending.add(tp)
            self._retry_at[tp] = self.clock.now_ms() + delay
            self.metrics["assign_failures"] += 1
            self._pause(tp)
            return None
        self._progress(tp, "load")
        self._retry_at.pop(tp, None)
        self._pending.discard(tp)
        self._seek_check[tp] = False
        self._lost.discard(tp)
        old = self._runtimes.get(tp)
        if old is not None:  # not expected: ``_install`` is for a partition without runtime
            self._event_keys.leave(old.event_dedup)
            self._state_budget.leave(old.engine)
        self._runtimes[tp] = rt
        self._event_keys.join(rt.event_dedup)
        if self._state_budget.limit is not None:  # without a limit nothing is measured
            self._state_budget.join(rt.engine)
        self.metrics["event_dedup_keys_shed"] = self._event_keys.shed
        if policy is not None:
            self._wm_policies[tp] = policy
        if self._event_time:
            rt.stopped_ms = None  # event timestamps know no downtime
            rt.leave_broker_time()  # nor append times
        elif rt.stopped_ms is not None:
            offset, since = self._stopped.get(tp, (None, 0))
            if offset == rt.next_offset:
                rt.stopped_ms = max(rt.stopped_ms, since)
            self._asleep[tp] = self.clock.now_ms()
        self._step_max_ts.pop(tp, None)
        self._rule_errors_seen[tp] = rt.engine.stats["rule_errors"]
        self._since[tp] = 0
        self._last_ckpt_ms[tp] = self.clock.now_ms()
        self._dirty.discard(tp)
        return rt

    def _load_runtime(self, tp: TopicPartition) -> PartitionRuntime:
        """The restored runtime of ``tp``, or a fresh one at the committed offset.

        Raises what ``store.load`` raises (the assignment then fails)."""
        topic, partition = tp
        self._waiting.discard(tp)
        if topic not in self._events_topics:
            return self._fresh_runtime(tp)  # never checkpointed: nothing to restore
        corrupt_before = getattr(self.store, "corrupt_count", None)
        data = self.store.load(topic, partition)
        corrupt_after = getattr(self.store, "corrupt_count", None)
        if data is None:
            if (
                isinstance(corrupt_before, int)
                and isinstance(corrupt_after, int)
                and corrupt_after > corrupt_before
            ):
                self._corrupt(tp, "unreadable snapshot")
            return self._fresh_runtime(tp)
        if data.get("topic") != topic or data.get("partition") != partition:
            self._corrupt(tp, "snapshot of another partition")
            return self._fresh_runtime(tp)
        try:
            rules, versions = self._rules_at(topic)
            rt = PartitionRuntime.restore(
                data,
                rules,
                self.config.state_ttl_ms,
                versions=versions,
                strict=self.config.strict,
                max_run_events_cap=self.config.max_run_events_cap,
                event_dedup_window_ms=self.config.event_dedup_window_ms,
                event_dedup_max_keys=self.config.event_dedup_max_keys,
            )
        except Exception as exc:  # noqa: BLE001  (any restore failure: corrupt snapshot)
            self._corrupt(tp, f"invalid snapshot: {exc}")
            return self._fresh_runtime(tp)
        end_offset = getattr(self.source, "end_offset", None)
        if callable(end_offset):
            end = end_offset(topic, partition)
            if type(end) is int and end >= 0 and rt.next_offset > end:  # < 0: unknown
                self._corrupt(tp, f"snapshot next_offset {rt.next_offset} past log end {end}")
                return self._fresh_runtime(tp)
            if type(end) is not int or end < 0 or rt.next_offset < end:  # unknown: be patient
                self._waiting.add(tp)
        self.metrics["snapshots_restored"] += 1
        untimed = rt.stopped_ms is None and rt.clock is None
        if untimed and not self._event_time and not self._no_save_time_logged:
            self._no_save_time_logged = True
            logger.warning(
                "partition %s: the snapshot was written by an older release and does not say when; "
                "the time the worker was down counts against within_ms (logged once)",
                tp,
            )
        for rule_id, why in rt.skipped_rules.items():
            self.metrics["snapshot_rules_skipped"] += 1
            logger.error(
                "partition %s: rule %r of the snapshot is refused now and was left out with its "
                "state: %s",
                tp,
                rule_id,
                why[:_MAX_REASON],
            )
        if rt.event_seen_error is not None:
            logger.error(
                "partition %s: the ids of resent events in the snapshot cannot be read (%s): a "
                "batch sent again now may count twice",
                tp,
                rt.event_seen_error[:_MAX_REASON],
            )
        if self._rules_ready:
            self._check_rules_read(rt)
            self._reconcile(rt)
        self._place(rt)  # a rule of the snapshot may run elsewhere now
        return rt

    def _check_rules_read(self, rt: PartitionRuntime) -> None:
        """Raise unless the rule feed has read what the writer of the snapshot had read."""
        tp, versions = (rt.topic, rt.partition), rt.rules_version
        require = getattr(self.rule_feed, "require", None)
        if not versions or not callable(require):
            return
        newest = max(versions.values())
        if not require(newest):
            self._rules_wait[tp] = newest
            raise _RulesBehind(
                f"its former owner knew rule change {newest}, which was not read here yet"
            )
        self._rules_wait.pop(tp, None)
        last_version = getattr(self.rule_feed, "last_version", None)
        if not callable(last_version):
            return
        for rule_id, version in versions.items():
            last = last_version(rule_id)
            if last is not None and last < version:
                raise RulesTopicRecreatedError(
                    f"partition {tp}: its saved state has version {version} of rule {rule_id!r}, "
                    f"but the newest one in the rules topic is {last}, so the topic was deleted "
                    "and created again. Changes of this rule would be ignored. Stop every worker, "
                    "clear the state of each partition and start them again (docs/runtime.md, "
                    "Rule hot deploy)"
                )

    def _fresh_runtime(self, tp: TopicPartition) -> PartitionRuntime:
        topic, partition = tp
        committed = self.source.committed(topic, partition)
        rules, versions = self._rules_at(topic)
        return PartitionRuntime(
            topic,
            partition,
            rules,
            self.config.state_ttl_ms,
            versions=versions,
            next_offset=0 if committed is None else committed,
            strict=self.config.strict,
            max_run_events_cap=self.config.max_run_events_cap,
            event_dedup_window_ms=self.config.event_dedup_window_ms,
            event_dedup_max_keys=self.config.event_dedup_max_keys,
        )

    def _corrupt(self, tp: TopicPartition, why: str) -> None:
        self.metrics["snapshot_corrupt"] += 1
        if self.config.fail_on_corrupt_snapshot:
            logger.error(
                "%s for partition %s: assignment failed (fail_on_corrupt_snapshot)", why, tp
            )
            raise _CorruptSnapshot(f"{why} for partition {tp}")
        logger.warning(
            "%s for partition %s: restarting from the committed offset, open runs are lost",
            why,
            tp,
        )

    def _revoke(self, tp: TopicPartition) -> None:
        """Checkpoint a partition no longer owned, then drop its runtime."""
        if tp in self._runtimes:
            self._checkpoint(tp)
            self.metrics["partitions_revoked"] += 1
        self._drop(tp)
        self._forget(tp)

    def _forget(self, tp: TopicPartition) -> None:
        """Drop the failure history of a partition no longer owned."""
        self._rules_wait.pop(tp, None)
        self._failures.pop(tp, None)
        self._retry_at.pop(tp, None)
        self._poison.pop(tp, None)
        self._stopped.pop(tp, None)
        self._episodes.pop(tp, None)
        self._newest_append.pop(tp, None)
        if self._markers is not None:
            self._markers.forget(tp)
        self._skips_logged = {s for s in self._skips_logged if s[0] != tp}
        self._lost.discard(tp)
        self._resume(tp)

    def _drop(self, tp: TopicPartition) -> None:
        rt = self._runtimes.pop(tp, None)
        if rt is not None:
            self._event_keys.leave(rt.event_dedup)
            self._state_budget.leave(rt.engine)
        self._wm_policies.pop(tp, None)
        self._step_max_ts.pop(tp, None)
        self._asleep.pop(tp, None)
        self._waiting.discard(tp)
        self._create_time.discard(tp)
        self._save_switch.discard(tp)
        self._clock_back.pop(tp, None)
        self._wm_errors_logged.pop(tp, None)
        self._rule_errors_seen.pop(tp, None)
        self._since.pop(tp, None)
        self._last_ckpt_ms.pop(tp, None)
        self._ckpt_took.pop(tp, None)
        self._quiet_ms.pop(tp, None)
        self._dirty.discard(tp)
        self._pending.discard(tp)
        self._seek_check.pop(tp, None)

    def _pause(self, tp: TopicPartition) -> None:
        """Pause ``tp`` on the source (optional ``pause`` method) while it waits for a retry."""
        if tp in self._paused:
            return
        pause = getattr(self.source, "pause", None)
        if not callable(pause):
            return
        try:
            pause(*tp)
        except Exception:
            logger.debug("pause of %s failed", tp, exc_info=True)
            return
        self._paused.add(tp)

    def _resume(self, tp: TopicPartition) -> None:
        """Resume ``tp`` if the worker paused it (rebuilt, or released)."""
        if tp not in self._paused:
            return
        self._paused.discard(tp)
        resume = getattr(self.source, "resume", None)
        if not callable(resume):
            return
        try:
            resume(*tp)
        except Exception:
            logger.debug("resume of %s failed", tp, exc_info=True)

    def paused_partitions(self) -> set[TopicPartition]:
        """Partitions the worker paused on the source (waiting for a delayed rebuild)."""
        return set(self._paused)

    def _reset(self, tp: TopicPartition, delay_ms: int = 0) -> None:
        """The runtime of ``tp`` is inconsistent: drop it (never checkpoint it) and rebuild it
        from the last good snapshot (or the committed offset), at once or after ``delay_ms``
        of clock time (then the partition stays pending until :meth:`_recover_pending`)."""
        self.metrics["partition_resets"] += 1
        self._skip.add(tp)  # the rest of the current batch is redelivered after the seek
        rt = self._runtimes.get(tp)
        if rt is not None:
            self._stopped[tp] = (rt.next_offset, rt.stopped_since(self.clock.now_ms()))
        self._drop(tp)
        if delay_ms <= 0:
            self._install(tp)
            return
        self.metrics["partition_backoffs"] += 1
        self._pending.add(tp)
        self._retry_at[tp] = self.clock.now_ms() + delay_ms
        self._pause(tp)

    def _backoff_ms(self, n: int) -> int:
        """Delay before retry ``n`` (``n``-th consecutive failure): 0 for the first."""
        if n <= 1:
            return 0
        base, cap = self.config.backoff_base_ms, self.config.backoff_max_ms
        return min(cap, base << min(n - 2, 62))

    def _note_failure(self, tp: TopicPartition, kind: str, offset: int | None = None) -> _Failures:
        """Count one more consecutive failure of ``tp``; ``kind`` says what clears it (a load
        or flush failure keeps the pending kind of an earlier failure)."""
        failures = self._failures.get(tp)
        if failures is None:
            failures = self._failures[tp] = _Failures()
        # a load or flush failure keeps the pending kind of an earlier failure (a record
        # failure must still be cleared by a record past its offset)
        if not (kind in ("load", "flush") and failures.count > 0):
            failures.kind = kind
            failures.offset = offset
        failures.count += 1
        return failures

    def _progress(self, tp: TopicPartition, kind: str, offset: int | None = None) -> None:
        """Real progress of ``tp``: clear the failure count if it is of ``kind`` (for a record,
        ``offset`` at or past the failing one), and the poison count past its offset."""
        failures = self._failures.get(tp)
        if failures is None:
            return
        if failures.kind == kind and (
            kind != "record"
            or (offset is not None and failures.offset is not None and offset >= failures.offset)
        ):
            failures.count = 0
            failures.kind = ""
            failures.offset = None
        if (
            kind == "record"
            and offset is not None
            and failures.poison_offset is not None
            and offset >= failures.poison_offset
        ):
            failures.poison_offset = None
            failures.poison_count = 0
        if failures.count == 0 and failures.poison_offset is None:
            del self._failures[tp]

    def _failed(
        self, tp: TopicPartition, rec: Record | None, exc: BaseException, *, poisonable: bool
    ) -> None:
        """Processing ``rec`` (``None``: a watermark advance) of ``tp`` raised ``exc``: count
        the failure, quarantine a poison record (only ``poisonable``, i.e. engine, errors),
        reset the partition with backoff."""
        # the text of an engine error may hold event data, which is not for /healthz
        why = f": {exc}" if isinstance(exc, TransientSinkError) else ""
        self._trouble(tp, f"it cannot be processed: {type(exc).__name__}{why}")
        if rec is None:
            failures = self._note_failure(tp, "watermark")
        else:
            failures = self._note_failure(tp, "record", rec.offset)
        limit = self.config.quarantine_after_resets
        if poisonable and rec is not None:
            if failures.poison_offset == rec.offset:
                failures.poison_count += 1
            else:
                failures.poison_offset, failures.poison_count = rec.offset, 1
            if limit is not None and failures.poison_count >= limit:
                self._quarantine(tp, rec, exc, failures.poison_count)
                failures.poison_offset, failures.poison_count = None, 0
                self._reset(tp)
                return
        self._reset(tp, self._backoff_ms(failures.count))

    def _quarantine(self, tp: TopicPartition, rec: Record, exc: BaseException, n: int) -> None:
        """Dead-letter a poison record; the replay of ``tp`` skips its offset."""
        reason = f"poison: {type(exc).__name__}: {str(exc)!r}"
        if len(reason) > _MAX_REASON:
            reason = reason[: _MAX_REASON - 3] + "..."
        logger.error(
            "partition %s offset %d failed %d times in a row; skipped to the dead letter (%s)",
            tp,
            rec.offset,
            n,
            reason,
        )
        self.metrics["records_quarantined"] += 1
        self._poison.setdefault(tp, set()).add(rec.offset)
        self._dead_letter(rec, reason)

    def _recover_pending(self) -> None:
        if not self._pending:
            return
        owned = self.source.assign()
        now = self.clock.now_ms()
        cap = self.config.backoff_max_ms
        for tp in sorted(self._pending):
            if tp not in owned:
                self._pending.discard(tp)
                self._forget(tp)
                continue
            newest = self._rules_wait.get(tp)
            if newest is not None:
                if not self.rule_feed.require(newest):  # type: ignore[attr-defined]
                    continue
                del self._rules_wait[tp]
            at = self._retry_at.get(tp)
            if at is not None and at > now:
                if at - now <= cap:
                    continue
                self._retry_at[tp] = now + cap  # the clock jumped backwards
                continue
            self._install(tp)

    # -- checkpoints ------------------------------------------------------------------------

    def _checkpoint(self, tp: TopicPartition) -> bool:
        """Flush the sink, save the snapshot of ``tp``, commit its ``next_offset``.

        Returns whether the snapshot was saved (see the module doc for failures)."""
        self._beat()
        if self._state_budget.keys_shed != self._shed_reported:
            # a watermark of this record loop may have shed: its incidents go out with this flush,
            # before the offset is committed past a snapshot that no longer holds the keys
            self._report_shed()
        rt = self._runtimes.get(tp)
        if rt is None:
            return False
        if rt.topic not in self._events_topics:
            self.metrics["checkpoint_skipped"] += 1
            return False
        if tp not in self.source.assign():
            # lost without a revoke callback: never commit it; count it once and stop
            # retrying (its snapshot stays the restore point of the next owner)
            self._dirty.discard(tp)
            if tp not in self._lost:
                self._lost.add(tp)
                self._episodes.pop(tp, None)
                self.metrics["checkpoint_skipped"] += 1
                logger.warning("partition %s is no longer owned; checkpoint skipped", tp)
            return False
        self._since[tp] = 0
        self._last_ckpt_ms[tp] = self.clock.now_ms()
        if tp in self._dirty:
            self._quiet_ms.pop(tp, None)
        flush = getattr(self.sink, "flush", None)
        if callable(flush):
            try:
                flush()
            except FatalSinkError:
                raise
            except Exception:
                self.metrics["checkpoint_failures"] += 1
                logger.exception("sink flush failed; replaying every dirty partition")
                self._flush_failed()
                return False
        self._beat()
        self._flush_dead_letter()
        self._beat()
        if not self._still_owner():  # the snapshot may be the new owner's by now
            self.metrics["checkpoint_skipped"] += 1
            return False
        self._beat()
        began = self._cpu()
        try:
            self.store.save(rt.topic, rt.partition, rt.snapshot(self._last_ckpt_ms[tp]))
        except Exception as exc:
            self.metrics["checkpoint_failures"] += 1
            self._trouble(tp, f"its state cannot be saved: {exc}", save=True)
            logger.exception("checkpoint of partition %s failed; offset not committed", tp)
            return False
        self._dirty.discard(tp)
        rt.shift_ms = 0
        self._stopped.pop(tp, None)
        self.metrics["checkpoints"] += 1
        took = round((self._cpu() - began) * 1000)
        self._ckpt_took[tp] = took
        self.metrics["checkpoint_ms"] += took
        self._progress(tp, "flush")
        poison = self._poison.get(tp)
        if poison is not None:  # offsets before the saved next_offset are never replayed
            poison.difference_update([o for o in poison if o < rt.next_offset])
            if not poison:
                del self._poison[tp]
        self._beat()
        if getattr(self.store, "commits_offsets", False):  # in the transaction of the snapshot
            self.source.note_commit({tp: rt.next_offset})  # type: ignore[attr-defined]
            self._episodes.pop(tp, None)
            return True
        try:
            self.source.commit({tp: rt.next_offset})
        except Exception as exc:  # CommitFailedError after a revoke/fencing included
            self.metrics["commit_failures"] += 1
            self._trouble(tp, f"its offset cannot be committed: {exc}", save=True)
            logger.warning("commit of partition %s failed", tp, exc_info=True)
        else:
            self._episodes.pop(tp, None)
        return True

    def checkpoint_pause_ms(self) -> int:
        """The least time from one checkpoint of a partition to the next (module doc,
        Checkpoints)."""
        took = sum(self._ckpt_took.values())
        return min(max(MAX_CKPT_PAUSE_MS, 2 * took), CKPT_SHARE * took)

    # -- health -----------------------------------------------------------------------------

    def _trouble(self, tp: TopicPartition, why: str, *, save: bool = False) -> None:
        """A failure of ``tp``. Only a save ends the episode at once: a partition that is taken
        over and fails again and again makes no progress. Otherwise it is over when the next try
        must have been long ago; ``save``: that of a save comes with the next interval."""
        now = self.clock.now_ms()
        since, last, quiet, _ = self._episodes.get(tp, (now, now, 0, ""))
        if now - last >= quiet:
            since = now
        again = self.config.backoff_max_ms
        if save:
            pause = self.checkpoint_pause_ms()
            again = max(again, self.config.snapshot_every_ms, QUIET_SAVE_MS, pause)
        self._episodes[tp] = (since, now, again * 3 // 2, why[:_MAX_REASON])

    def troubles(self) -> dict[TopicPartition, tuple[int, str]]:
        """Partitions that make no progress: for how many ms, and why. For any thread."""
        now = self.clock.now_ms()
        out = {
            # one failure is not a long one, only because the next try comes late
            tp: ((now if tp in self._pending else last) - since, why)
            for tp, (since, last, quiet, why) in list(self._episodes.items())
            if tp in self._pending or now - last < quiet
        }
        for tp, (seconds, behind_ms) in list(self._clock_back.items()):
            ms = round(seconds * 1000)
            if seconds > STEP_BACK_LASTS_S and tp not in self._lost and ms > out.get(tp, (0,))[0]:
                out[tp] = (ms, f"broker clock went back {behind_ms / 1000:.0f} s")
        markers = self._markers
        for tp in () if markers is None else list(self._runtimes):
            assert markers is not None
            unwritten = None if tp in self._lost else markers.trouble(tp)
            ms = markers.failing_ms(tp)
            if unwritten is not None and ms > out.get(tp, (0,))[0]:
                out[tp] = (ms, unwritten)
        return out

    def _write_markers(self) -> None:
        """Ask for a time marker for each partition in broker time that has an alert due."""
        markers = self._markers
        if markers is None:
            if self._no_marker_writer and any(rt.clock for rt in self._runtimes.values()):
                self._no_marker_writer = False
                logger.warning(
                    "partitions take the time from the log, but this Worker has no marker_writer: "
                    "in a quiet partition an absence only alerts when the next record comes"
                )
            return
        now = self.clock.now_ms()
        for tp, rt in self._runtimes.items():
            clock = rt.clock
            if (
                clock is not None
                and rt.topic in self._events_topics
                and rt.topic not in self._routed_topics  # its time is that of the sources
                and tp not in self._lost
            ):
                if clock.last_ms is not None and clock.last_ms > now:
                    markers.seen(tp, clock.last_ms)
                markers.consider(tp, rt.engine.next_alert_deadline())
        self.metrics["time_markers_written"] = markers.written
        self.metrics["time_marker_errors"] = markers.errors

    def _watch_broker_clocks(self) -> None:
        """Note for how long the append times of a partition have been behind. Only the thread of
        the worker may ask that (``BrokerClock.stuck_for``), so :meth:`troubles` reads the note."""
        for tp, rt in self._runtimes.items():
            clock = rt.clock
            if clock is not None and clock.behind_ms:
                _, most = self._clock_back.get(tp, (0.0, 0))  # it catches up while it goes on
                stuck = clock.stuck_for(self._monotonic())
                self._clock_back[tp] = (stuck, max(most, clock.behind_ms))
            elif self._clock_back:
                self._clock_back.pop(tp, None)

    def positions(self) -> dict[TopicPartition, tuple[int, int | None]]:
        """The next offset of each partition that is being read, and the end of its log that the
        source knows of. For any thread."""
        end_offset = getattr(self.source, "cached_end_offset", None)
        out: dict[TopicPartition, tuple[int, int | None]] = {}
        for tp, rt in list(self._runtimes.items()):
            if tp not in self._lost:
                out[tp] = (rt.next_offset, end_offset(*tp) if callable(end_offset) else None)
        return out

    def owned_partitions(self) -> int:
        """How many partitions the source owns, also those without a runtime. For any thread."""
        assign = getattr(self.source, "assign", None)
        return len(assign()) if callable(assign) else len(self.positions())

    def resubscribe(self, owned_too: bool = False) -> None:
        """Join the group again with a new consumer, if the source can. For any thread.
        ``owned_too``: for a partial assignment, also if it owns partitions, which it gives up
        as in a rebalance first."""
        again = getattr(self.source, "resubscribe", None)
        if callable(again):
            if owned_too:
                again(owned_too=True)
            else:
                again()

    def reconnect(self, address: str) -> bool:
        """Read through a new consumer that starts at the broker ``address``, if the source can:
        the leader of a partition may be cut off from the other brokers. For any thread. False if
        it will not (it cannot, or reads no partition)."""
        again = getattr(self.source, "reconnect", None)
        return callable(again) and again(address) is not False

    def _flush_dead_letter(self) -> None:
        """Before the offsets move past the refused records; a failure is only counted."""
        flush = getattr(self.dead_letter, "flush", None)
        if not callable(flush):
            return
        try:
            flush()
        except Exception:
            self.metrics["dead_letter_failures"] += 1
            logger.warning("dead letter flush failed", exc_info=True)

    def _flush_failed(self) -> None:
        """The sink could not deliver some match emitted since its last good flush.

        Every such match came from a partition with records processed since its last good
        checkpoint (a successful save always follows a successful flush), i.e. a dirty one.
        The sink is told first (optional ``on_flush_failed()``, e.g. ``DedupSink`` forgets the
        unflushed ids), then each dirty partition is reset to its last good snapshot, so the
        replay re-emits the lost matches and no later commit can pass them."""
        hook = getattr(self.sink, "on_flush_failed", None)
        if callable(hook):
            try:
                hook()
            except Exception:
                logger.exception("sink on_flush_failed() raised")
        for tp in sorted(self._dirty):
            self._trouble(tp, "its alerts cannot be written")
            self._reset(tp, self._backoff_ms(self._note_failure(tp, "flush").count))

    def _checkpoint_due(self) -> None:
        now = self.clock.now_ms()
        pause = self.checkpoint_pause_ms()
        if not self._event_time and self._wm_policies:
            first = min(self.config.snapshot_every_ms, QUIET_SAVE_MS)
            for tp in sorted(set(self._runtimes) - self._dirty - set(self._asleep) - self._lost):
                if self._runtimes[tp].clock is not None:
                    continue  # its time stands still: the last save still says everything
                wait = self._quiet_ms.get(tp, first)
                if 0 <= now - self._last_ckpt_ms[tp] < max(wait, pause):
                    continue  # (below 0: the clock jumped backwards)
                self._last_ckpt_ms[tp] = now
                self._quiet_ms[tp] = min(2 * wait, QUIET_SAVE_MS)
                if self._runtimes[tp].engine.has_pending_deadlines():
                    self._checkpoint(tp)
        if not self._dirty:
            return
        every = max(self.config.snapshot_every_ms, pause)
        for tp in sorted(self._dirty):
            last = self._last_ckpt_ms.get(tp, now)
            if now < last:  # the clock jumped backwards: restart the interval
                self._last_ckpt_ms[tp] = now
            elif now - last >= every:
                self._checkpoint(tp)

    def stop(self) -> None:
        """Clean stop: checkpoint every owned partition (flush, save, commit).

        The worker stays usable; closing the source is the caller's job."""
        for tp in sorted(self._runtimes):
            self._checkpoint(tp)

    # -- rules ------------------------------------------------------------------------------

    def _apply_rule_update(self, update: RuleUpdate) -> None:
        rule_id, rule, version = update.rule_id, update.rule, update.version
        if isinstance(version, bool) or not isinstance(version, int) or version < 0:
            self._reject(rule_id, f"invalid version {version!r} (must be an int >= 0)")
            return
        known = self._versions.get(rule_id)
        if known is not None and (
            version < known or (version == known and (rule is None or rule_id not in self._rules))
        ):
            return  # stale, replayed, or same-version tombstone semantics
        held = self._held.get(rule_id)
        if held is not None and version < held.version:
            return  # older than the update that waits for another ["meta"]
        self._held.pop(rule_id, None)
        if rule is not None:
            try:
                Engine().add_rule(rule)  # compile check before touching any runtime
            except (ValueError, TypeError, NotImplementedError) as exc:
                self._reject(rule_id, f"{type(exc).__name__}: {exc}")
                return
            home = None if self._routed is None else self._routed.home(rule)
            split = self._split(rule, home)
            if split is not None:
                if self._routed is not None:  # another ["meta"] may route it
                    self._held[rule_id] = update
                self._reject(rule_id, split)
                return
            self._rules[rule_id] = rule
            self._set_home(rule_id, home)
            self._check_semantics(rule)
            self._check_bound(rule)
        else:
            self._rules.pop(rule_id, None)
            self._homes.pop(rule_id, None)
        self._versions[rule_id] = version
        self._rejected.pop(rule_id, None)
        for rt in self._runtimes.values():
            if rule is None or self._placed(rule_id, rt.topic):
                rt.apply_rule(update)
            else:
                rt.forget_rule(rule_id)
        self.metrics["rule_updates"] += 1

    # -- routed rules -----------------------------------------------------------------------

    def _split(self, rule: Rule, home: str | None) -> str | None:
        """Why no partition here has all the events that ``rule`` needs together, or ``None``
        (:func:`~patternstudio.runtime.topics.split_reason`). A routed rule has them all in its
        routed topic."""
        if home is not None:
            return split_reason(rule, {}, {home: SharedTopic()})
        return split_reason(rule, self.config.topics, self.config.shared_topics)

    def _set_home(self, rule_id: str, home: str | None) -> None:
        if home is None:
            self._homes.pop(rule_id, None)
        else:
            self._homes[rule_id] = home

    def _placed(self, rule_id: str, topic: str) -> bool:
        """Whether rule ``rule_id`` runs on the partitions of ``topic``: a routed rule on those of
        its routed topic only, any other rule on those of the events topics only."""
        if self._routed is None:
            return True
        home = self._homes.get(rule_id)
        if topic in self._routed_topics:
            return home == topic
        return home is None

    def _rules_at(self, topic: str) -> tuple[dict[str, Rule], dict[str, int]]:
        """The rules of the partitions of ``topic``, and the versions to give them: those of
        tombstones too, but none of a rule that runs elsewhere."""
        if self._routed is None:
            return self._rules, self._versions
        rules = {i: r for i, r in self._rules.items() if self._placed(i, topic)}
        versions = {i: v for i, v in self._versions.items() if i not in self._rules or i in rules}
        return rules, versions

    def _place(self, rt: PartitionRuntime) -> None:
        """Bring the rules of ``rt`` in line with where each rule runs: forget those that run
        elsewhere, with their state, and add those that run here."""
        if self._routed is None:
            return
        for rule_id in rt.rules_version:
            if rule_id in self._rules and not self._placed(rule_id, rt.topic):
                rt.forget_rule(rule_id)
        for rule_id, rule in self._rules.items():
            if self._placed(rule_id, rt.topic):
                rt.apply_rule(RuleUpdate(rule_id, rule, self._versions[rule_id]))

    def _join(self, topics: frozenset[str]) -> None:
        """Note the routed topics that the source reads."""
        own = set(self.config.events_topics)
        for topic in sorted(topics - self._routed_topics):
            if topic in own:
                logger.error(
                    "routed topic %r is also an events topic of this worker: it is read as such, "
                    "and no routed rule runs on it",
                    topic,
                )
                continue
            self._routed_topics.add(topic)
            self._events_topics.add(topic)
            self._shared_topics[topic] = SharedTopic()  # the router names the stream of each copy
        self._joined = topics

    def _follow_routes(self) -> None:
        """Read the routed topics of the routes of now, and run each rule where ``["meta"]`` says
        (module doc, Routed topics)."""
        routed = self._routed
        if routed is None:
            return
        topics_changed, meta_changed = routed.refresh()
        if meta_changed:
            self._rehome()
        if not topics_changed or routed.topics == self._joined:
            return
        subscribe = getattr(self.source, "subscribe", None)
        if not callable(subscribe):
            logger.error("the source cannot change its topics: the routed topics are not read")
            self._joined = routed.topics
            return
        joined, left = sorted(routed.topics - self._joined), sorted(self._joined - routed.topics)
        own = self.config.events_topics
        subscribe([*own, *sorted(routed.topics - set(own))])
        self._join(routed.topics)
        logger.info(
            "routed topics: reading %s%s%s",
            ", ".join(sorted(routed.topics)) or "none",
            f"; joined {', '.join(joined)}" if joined else "",
            f"; left {', '.join(left)}" if left else "",
        )

    # -- routed partitions (module doc, Routed topics) --------------------------------------

    def _take_routed(
        self, tp: TopicPartition, rt: PartitionRuntime, rec: Record, arrival: int
    ) -> bool:
        """Note a record of a routed partition, and run the copies that are due; ``False`` if that
        failed and the partition was reset."""
        order = rt.routed
        if order is None:
            order = rt.routed = RoutedOrder(rt.next_offset)
        assert self._routed is not None
        order.sources = self._routed.sources(rec.topic)
        kind = order.take(rec, self._monotonic())
        if kind == "other" and rec.value:
            self.metrics["routed_without_source"] += 1
            reason = "routed_without_source: the copy has no header patternstudio-source"
            self._log_skip(rec, "invalid", reason)
            self._dead_letter(rec, reason)
        return self._release_routed(tp, rt, arrival)

    def _release_routed(self, tp: TopicPartition, rt: PartitionRuntime, arrival: int) -> bool:
        """Run the copies of a routed partition that are due, in the order of their sources, then
        move its time to where the sources are; ``False`` if that failed and it was reset."""
        order = rt.routed
        assert order is not None
        order.max_wait_s = self.config.routed_max_wait_ms / 1000
        order.max_held = self.config.routed_max_held
        for rec, key, how in order.release(self._monotonic()):
            if how:
                self.metrics[f"routed_{how}"] += 1
                if (tp, how) not in self._skips_logged:
                    self._skips_logged.add((tp, how))
                    logger.warning(
                        "routed partition %s: a copy is run %s (source %s:%d offset %d): %s "
                        "(logged once; metrics routed_forced and routed_late)",
                        tp,
                        "out of the order of its sources" if how == "late" else "before its turn",
                        key[1],
                        key[2],
                        key[3],
                        "a copy with a later source time was run before it"
                        if how == "late"
                        else "a source partition has said nothing for too long",
                    )
            if not self._offer_routed(tp, rt, rec, key, arrival):
                return False
        time_ms = order.time_ms()
        if time_ms is not None and not self._event_time:
            clock = rt.clock
            if clock is None or clock.time_ms is None or time_ms > clock.time_ms:
                at = Record(tp[0], tp[1], max(order.read_offset - 1, 0), None, b"", time_ms, True)
                if self._read_time(tp, rt, at, arrival) is None:
                    return False
        rt.next_offset = order.low()
        return True

    def _offer_routed(
        self,
        tp: TopicPartition,
        rt: PartitionRuntime,
        copy: Record,
        key: tuple[int, str, int, int],
        arrival: int,
    ) -> bool:
        """Run one copy at the time of its source; ``False`` if that failed and the partition was
        reset. Its event id is where its source record is, as for the rules of the events topic."""
        ts = key[0]
        clock = rt.clock
        if not self._event_time and clock is not None and clock.time_ms is not None:
            # a late or forced copy runs at the time reached: its source time is behind it, which
            # is no step back of a broker clock (module doc, Routed topics)
            ts = max(ts, clock.time_ms)
        rec = replace(copy, ts_ms=ts, append_time=True)
        rule_now: int | None = None
        if not self._event_time:
            rule_now = self._read_time(tp, rt, rec, arrival)
            if rule_now is None:
                return False
        poison = self._poison.get(tp)
        if poison and rec.offset in poison:
            return True  # quarantined: already dead-lettered
        try:
            event, ts_ms = decode_record(rec)
            stream = self._shared_stream(rec, event, self._shared_topics[rec.topic])
        except DecodeError as exc:
            self._log_skip(rec, "invalid", exc.reason)
            self._dead_letter(rec, exc.reason)
            return True
        seen_id = self._event_id(rec) if rec.headers else None
        if seen_id is not None and rt.event_dedup.is_repeat(seen_id, rec.ts_ms):
            rt.event_dedup.seen(seen_id, rec.ts_ms)
            self.metrics["event_repeats_dropped"] += 1
            return True
        try:
            matches = rt.engine.on_event(
                event, ts_ms, stream, event_id=f"{key[1]}:{key[2]}:{key[3]}", now_ms=rule_now
            )
        except Exception as exc:  # engine error: poisonable
            logger.exception("engine failed on %s offset %d; resetting", tp, rec.offset)
            self._failed(tp, rec, exc, poisonable=True)
            return False
        for overflow in rt.engine.take_overflows():
            self._overflow(*overflow)
        if self._state_budget.keys_shed != self._shed_reported:
            self._report_shed()
        if seen_id is not None:
            rt.event_dedup.seen(seen_id, rec.ts_ms)
            self.metrics["event_dedup_keys_shed"] = self._event_keys.shed
        self.metrics["events"] += 1
        self._count_stream(rt, stream)
        n_matches = 0
        try:
            for m in matches:
                self.sink.emit(m)
                n_matches += 1
        except FatalSinkError:
            raise
        except Exception as exc:  # sink error: never poison
            logger.exception("sink emit failed for %s offset %d; resetting", tp, rec.offset)
            self._failed(tp, rec, exc, poisonable=False)
            return False
        finally:
            self.metrics["matches"] += n_matches
        self._dirty.add(tp)
        policy = self._wm_policies.get(tp)
        if self._event_time and policy is not None:
            # the idle clock of a routed partition is the time of its sources (module doc)
            wm = self._next_watermark(tp, rt, policy, ts_ms, key[0])
            if wm is not None and not self._apply_watermark(tp, rt, wm):
                return False
        return True

    def _routed_tick(self) -> None:
        """Run the copies that waited too long although no record came (module doc, Routed
        topics), and note the warning of those that wait."""
        if not self._routed_topics:
            return
        now_s = self._monotonic()
        waited = 0.0
        for tp, rt in list(self._runtimes.items()):
            order = rt.routed
            if order is None or not order.held() or tp in self._skip:
                continue
            due = order.waited_s(now_s) >= order.max_wait_s or order.held() > order.max_held
            if due and self._release_routed(tp, rt, self.clock.now_ms()):
                self._dirty.add(tp)
            if rt.routed is not None:
                waited = max(waited, rt.routed.waited_s(now_s))
        self._routed_warning = "routed_waiting" if waited >= ROUTED_WARN_S else None

    def routed_held(self) -> int:
        """Copies held back over the routed partitions (for the metrics)."""
        return sum(rt.routed.held() for rt in self._runtimes.values() if rt.routed is not None)

    def _rehome(self) -> None:
        """``["meta"]`` changed: a rule may run elsewhere now, or nowhere, or again."""
        assert self._routed is not None
        moved = []
        for rule_id, rule in list(self._rules.items()):
            home = self._routed.home(rule)
            if home == self._homes.get(rule_id):
                continue
            split = self._split(rule, home)
            if split is not None:  # as if its update came now
                self._held[rule_id] = RuleUpdate(rule_id, rule, self._versions.pop(rule_id))
                del self._rules[rule_id]
                self._homes.pop(rule_id, None)
                for rt in self._runtimes.values():
                    rt.forget_rule(rule_id)
                self._reject(rule_id, split)
                continue
            self._set_home(rule_id, home)
            moved.append(rule_id)
        for rt in self._runtimes.values():
            self._place(rt)
        for update in list(self._held.values()):
            assert update.rule is not None
            if self._split(update.rule, self._routed.home(update.rule)) is None:
                self._apply_rule_update(update)
        if moved:
            logger.info("rules that run elsewhere after a change of the config: %s", moved)

    def _check_bound(self, rule: Rule) -> None:
        """Log, once per rule and bound, that the cap of this worker clamps the bound of a rule."""
        cap = self.config.max_run_events_cap
        bound = max((n for _, n in run_bounds(rule)), default=0)
        if bound <= cap or (rule.id, bound) in self._clamps_logged:
            return
        self._clamps_logged[(rule.id, bound)] = None
        if len(self._clamps_logged) > _MAX_CLAMPS_LOGGED:
            del self._clamps_logged[next(iter(self._clamps_logged))]
        logger.warning(
            "rule %r states max_run_events %d, above --max-run-events-cap %d of this worker: its "
            "runs are clamped to %d events per step",
            rule.id,
            bound,
            cap,
            cap,
        )

    def _report_shed(self) -> None:
        """Report the states shed for the memory limit (module doc, State limit): an incident per
        shed, and the partitions that lost one are saved again."""
        budget = self._state_budget
        self._shed_reported = budget.keys_shed
        owners = {id(rt.engine): tp for tp, rt in self._runtimes.items()}
        for engine in budget.take_touched():
            tp = owners.get(id(engine))
            if tp is not None:
                self._dirty.add(tp)
        if not self._shed_logged:
            self._shed_logged = True
            logger.warning(
                "the engine state went over --max-state-bytes %s: the keys updated longest ago are "
                "shed, their open windows and sequences lost (metric state_keys_shed, dead-letter "
                "incidents state_shed, health warning state_shedding; logged once)",
                budget.limit,
            )
        incident = getattr(self.dead_letter, "incident", None)
        for shed in budget.take_shed():
            if incident is None:
                continue
            try:
                incident(incident_record("state_shed", *shed))
            except Exception:
                self.metrics["dead_letter_failures"] += 1
                if not self._dl_failure_logged:
                    self._dl_failure_logged = True
                    logger.exception(
                        "a shed state of rule %r could not be handed to the dead letter; it is "
                        "counted anyway (logged once, counted in metrics['dead_letter_failures'])",
                        shed.rule_id,
                    )

    def _overflow(self, rule_id: str, key: str, ts_ms: int) -> None:
        """Report a run dropped at its bound (module doc, Run bounds)."""
        counts = self._run_overflows
        if rule_id not in counts and len(counts) >= _MAX_OVERFLOW_SERIES:
            del counts[next(iter(counts))]
        counts[rule_id] = counts.get(rule_id, 0) + 1
        incident = getattr(self.dead_letter, "incident", None)
        if incident is None:
            return
        try:
            incident(incident_record("overflow", rule_id, key, ts_ms))
        except Exception:
            self.metrics["dead_letter_failures"] += 1
            if not self._dl_failure_logged:
                self._dl_failure_logged = True
                logger.exception(
                    "an overflow of rule %r could not be handed to the dead letter; it is counted "
                    "anyway (logged once, counted in metrics['dead_letter_failures'])",
                    rule_id,
                )

    def _reject(self, rule_id: str, reason: str) -> None:
        reason = reason[:_MAX_REASON]
        self.metrics["rule_rejected"] += 1
        rejected = self._rejected
        rejected.pop(rule_id, None)  # re-insert: most recent last
        rejected[rule_id] = reason
        if len(rejected) > _MAX_REJECTED:
            del rejected[next(iter(rejected))]
        logger.warning("rule update %r rejected: %s", rule_id, reason)

    def _check_semantics(self, rule: Rule) -> None:
        """Warn (once per rule id) about an event-time rule under a processing-time watermark.

        No behaviour change: such a rule drops events older than the clock minus its
        allowed lateness and its deadlines fire by wall clock (see ``WorkerConfig``)."""
        if (
            rule.time_semantics == "event"
            and isinstance(self.config.watermark, ProcessingTimeWatermark)
            and rule.id not in self._mismatch_warned
        ):
            self._mismatch_warned[rule.id] = None
            if len(self._mismatch_warned) > _MAX_MISMATCH_WARNED:
                del self._mismatch_warned[next(iter(self._mismatch_warned))]
            self.metrics["semantics_mismatch"] += 1
            logger.warning(
                "rule %r uses time_semantics='event' but the worker's watermark is "
                "processing-time: events older than the clock minus allowed_lateness_ms are "
                "dropped as late and deadlines fire by wall clock; configure "
                "EventTimeWatermark",
                rule.id,
            )

    def _poll_rules(self) -> bool:
        """Poll the rule feed; returns whether the rule set is complete (caught up)."""
        feed = self.rule_feed
        if self._rules_ready:
            for update in feed.poll():
                self._apply_rule_update(update)
            return True
        caught_up = getattr(feed, "caught_up", None)
        if callable(caught_up):
            for update in feed.poll():
                self._apply_rule_update(update)
            if not caught_up():
                return False
        else:
            for _ in range(_MAX_FEED_POLLS):
                updates = feed.poll()
                for update in updates:
                    self._apply_rule_update(update)
                if not updates:
                    break
            else:
                return False
        self._rules_ready = True
        for tp in sorted(self._runtimes):
            rt = self._runtimes[tp]
            try:
                self._check_rules_read(rt)
            except _RulesBehind:
                self._reset(tp)  # which waits
                continue
            self._reconcile(rt)
        return True

    def _reconcile(self, rt: PartitionRuntime) -> None:
        authoritative = getattr(self.rule_feed, "authoritative", None)
        if callable(authoritative) and not authoritative():
            self.metrics["rules_reconcile_skipped"] += 1
            logger.warning(
                "partition %s: rule feed not authoritative; restored rules kept",
                (rt.topic, rt.partition),
            )
            rt.reconcile(*self._rules_at(rt.topic), authoritative=False)
            self._place(rt)
            return
        # a rule that runs elsewhere is unknown here: it goes, with its state
        removed = rt.reconcile(*self._rules_at(rt.topic), authoritative=True)
        if removed:
            self.metrics["rules_reconciled"] += len(removed)
            logger.warning(
                "partition %s: removed rules unknown to the rule feed: %s",
                (rt.topic, rt.partition),
                removed,
            )

    # -- stalls -----------------------------------------------------------------------------

    def _tick(self) -> int:
        """Read the clock; if it jumped since the last call, the worker stalled (module doc)."""
        now = self.clock.now_ms()
        seen, self._seen_ms = self._seen_ms, now
        if seen is not None and now - seen >= self._stall_ms:
            self._stalled(seen, now)
        return now

    def _stalled(self, since: int, now: int) -> None:
        self.metrics["stalls"] += 1
        self._unconfirmed = True
        logger.warning(
            "the worker stood still for %d ms; checking that it still owns its partitions",
            now - since,
        )
        if self._event_time:
            return
        for tp, rt in self._runtimes.items():
            if rt.clock is not None:
                continue  # the time of the log did not stop
            rt.stop_timers(since)
            self._asleep[tp] = now
            self._waiting.add(tp)  # what came meanwhile is still to be fetched

    def _still_owner(self) -> bool:
        """False while a stall may have cost the worker its partitions."""
        self._tick()
        if self._unconfirmed and self.source.confirm_ownership():  # type: ignore[attr-defined]
            self._unconfirmed = False
            self._tick()  # it may have stalled again while it waited for the answer
        return not self._unconfirmed

    def _put_back(self, records: list[Record]) -> None:
        """Let the source deliver these records again."""
        self.metrics["records_discarded"] += len(records)
        for tp in sorted({(r.topic, r.partition) for r in records}):
            rt = self._runtimes.get(tp)
            if rt is None:
                continue
            try:
                self.source.seek(rt.topic, rt.partition, rt.next_offset)
            except Exception as exc:
                logger.exception("seek of partition %s failed; resetting", tp)
                self._failed(tp, None, exc, poisonable=False)
                continue
            self._seek_check[tp] = False

    # -- processing -------------------------------------------------------------------------

    def step(self) -> int:
        """Poll the rule feed, recover failed partitions, poll the source once and process.

        Returns the number of records polled, minus those discarded because their partition is
        backing off (so 0 while the rule feed has not caught up, and when only backing-off
        partitions delivered records: :meth:`run` then sleeps)."""
        self._beat()
        self._tick()
        self._follow_routes()  # before the rules: where they run depends on ["meta"]
        if not self._poll_rules():
            self._maybe_publish_metrics()
            return 0
        self._beat()
        self._recover_pending()
        if self._fatal is not None:
            raise self._fatal
        for component in (self.sink, self.dead_letter, self.store, self._marker_writer):
            serve = getattr(component, "serve", None)
            if callable(serve):
                serve()
        self._beat()
        confirmed = self._still_owner()
        self._beat()
        polled = self._tick()
        records = self.source.poll(self.config.poll_max)
        self._tick()
        if self._unconfirmed or not confirmed:
            self._put_back(records)
            self._maybe_publish_metrics()
            return 0
        self._beat()
        backing_off = self._process(records) if records else 0
        self._routed_tick()
        self._tick()
        if self._unconfirmed:  # the next step asks
            self._step_max_ts.clear()
            self._maybe_publish_metrics()
            return 0
        if self._asleep:
            self._wake_partitions(full_poll=len(records) >= self.config.poll_max)
        self._advance_watermarks(polled)
        self._watch_broker_clocks()
        self._write_markers()
        if self._state_budget.keys_shed != self._shed_reported:  # a watermark may shed too
            self._report_shed()
        self._checkpoint_due()
        self._maybe_publish_metrics()
        return len(records) - backing_off

    # -- metrics publication ----------------------------------------------------------------

    @property
    def metrics_text(self) -> str:
        """The Prometheus text of the last :meth:`publish_metrics` (``""`` before the first).

        Safe to read from any thread: it is an immutable ``str`` replaced atomically."""
        return self._metrics_text

    def publish_metrics(self) -> str:
        """Render the metrics (:meth:`Metrics.from_worker`) **on the calling thread**, which
        must be the worker's, and publish the text as :attr:`metrics_text`; returns it."""
        from patternstudio.runtime.metrics import Metrics  # metrics imports worker types

        text = Metrics.from_worker(self).render_prometheus()
        self._metrics_text = text
        self._metrics_published_ms = self.clock.now_ms()
        return text

    def _maybe_publish_metrics(self) -> None:
        interval = self.config.metrics_interval_ms
        if interval is None:
            return
        now = self.clock.now_ms()
        last = self._metrics_published_ms
        if last is not None and 0 <= now - last < interval:
            return
        try:
            self.publish_metrics()
        except Exception:
            self.metrics["metrics_publish_failures"] += 1
            self._metrics_published_ms = now  # do not retry a failing render every step
            logger.exception("metrics publication failed")

    def _wake(self, tp: TopicPartition, now: int) -> None:
        """Start the timers of a restored partition (module doc, Downtime)."""
        del self._asleep[tp]
        self._runtimes[tp].start_timers(now)

    def _wake_partitions(self, *, full_poll: bool) -> None:
        """Wake every partition that has nothing to wait for any more, or waited long enough."""
        now = self.clock.now_ms()
        for tp, restored in list(self._asleep.items()):
            stopped = self._runtimes[tp].stopped_ms
            assert stopped is not None
            patience = restored - stopped if full_poll else 0
            if tp in self._waiting:  # its first fetch has not arrived yet
                patience = max(patience, FIRST_FETCH_MS)
            if not 0 <= now - restored < patience:
                self._wake(tp, now)

    def _advance_watermarks(self, now: int) -> None:
        """Ask every partition's policy for a watermark and apply the newer ones.

        ``now`` is the clock before the poll of this step (module doc, Stalls)."""
        max_ts = self._step_max_ts
        if not self._wm_policies:
            max_ts.clear()
            return
        topics = self._events_topics
        touched: set[TopicPartition] = set()
        try:
            for tp in sorted(self._wm_policies):
                rt = self._runtimes.get(tp)
                policy = self._wm_policies.get(tp)
                if rt is None or policy is None or rt.topic not in topics or tp in self._asleep:
                    continue  # dropped by a reset earlier in this loop / unconfigured topic
                at = now
                if rt.topic in self._routed_topics:
                    # broker time: the progress of the sources moves its time. Event time: the
                    # idle timeout counts on the time of the sources, not on the wall clock, so a
                    # router that stands still holds it back (module doc, Routed topics)
                    source_ms = None if rt.routed is None else rt.routed.time_ms()
                    if not self._event_time or source_ms is None:
                        continue
                    at = source_ms
                if rt.clock is not None:
                    continue  # only its log moves the time
                wm = self._next_watermark(tp, rt, policy, max_ts.pop(tp, None), at)
                if wm is not None:
                    self._beat()
                    touched.add(tp)
                    self._apply_watermark(tp, rt, wm)
        finally:
            max_ts.clear()
            self._collect_rule_errors(touched)

    def _next_watermark(
        self,
        tp: TopicPartition,
        rt: PartitionRuntime,
        policy: WatermarkPolicy,
        event_ts: int | None,
        now: int,
    ) -> int | None:
        """The policy's watermark if it is valid and newer than the partition's."""
        try:
            wm = policy.advance(rt.partition, event_ts, now)
        except Exception as exc:  # noqa: BLE001  (counted, logged once per failure)
            self._watermark_error(tp, f"raised {type(exc).__name__}: {exc}", exc)
            return None
        if wm is None:
            return None
        if not is_watermark(wm):
            self._watermark_error(tp, f"returned a {type(wm).__name__}, not an int64")
            return None
        if rt.watermark is not None and wm <= rt.watermark:
            return None  # never backwards (e.g. clock jump, restored watermark)
        return wm

    def _apply_watermark(self, tp: TopicPartition, rt: PartitionRuntime, wm: int) -> bool:
        """Advance ``tp`` to ``wm`` and emit what fires; ``False`` if that failed and the
        partition was reset."""
        n_matches = 0
        try:
            matches = rt.advance_watermark(wm, every_event=self._event_time)
            for m in matches:
                self.sink.emit(m)
                n_matches += 1
        except FatalSinkError:
            raise
        except Exception as exc:
            logger.exception("watermark %d of partition %s failed; resetting", wm, tp)
            self._failed(tp, None, exc, poisonable=False)
            return False
        finally:
            self.metrics["matches"] += n_matches
        if self._failures:
            self._progress(tp, "watermark")
        self.metrics["watermarks"] += 1
        if matches:
            self._dirty.add(tp)  # unsaved work: flushed and saved at the checkpoint
        return True

    def _read_time(
        self, tp: TopicPartition, rt: PartitionRuntime, rec: Record, arrival: int
    ) -> int | None:
        """The time of ``rec`` in broker time, once what was due before it is emitted; ``None`` if
        that failed and the partition was reset. ``rec`` has an append time, or ``tp`` is in broker
        time already (module doc, Broker time)."""
        clock = rt.clock
        if not rec.append_time:
            assert clock is not None and clock.time_ms is not None
            self._create_time.add(tp)
            if (tp, "create_time") not in self._skips_logged:
                self._skips_logged.add((tp, "create_time"))
                logger.warning(
                    "partition %s offset %d has no append time, but earlier records had one: was "
                    "message.timestamp.type of the topic set back to CreateTime? Until append "
                    "times return, time stands still in this partition, and no absence alerts "
                    "(logged once)",
                    tp,
                    rec.offset,
                )
            return clock.time_ms
        if self._create_time:
            self._create_time.discard(tp)
        switched = clock is None
        if clock is None:
            self._asleep.pop(tp, None)
            self._waiting.discard(tp)
            rt.enter_broker_time(arrival, rec.ts_ms)
            clock = rt.clock
            assert clock is not None
            if tp in self._dirty or rt.engine.state_size():
                self._save_switch.add(tp)
        steps, watermark = clock.steps_back, rt.watermark
        n_matches = 0
        try:
            if tp in self._wm_policies:
                now, matches = rt.advance_to(rec.ts_ms)
            else:  # watermarks are disabled
                now, matches = clock.read(rec.ts_ms), []
            if matches:
                for m in matches:
                    self.sink.emit(m)
                    n_matches += 1
        except FatalSinkError:
            raise
        except Exception as exc:
            logger.exception("deadlines before %s offset %d failed; resetting", tp, rec.offset)
            # a failure of this record: that the ones before it are replayed is no progress
            self._failed(tp, rec, exc, poisonable=False)
            return None
        finally:
            if n_matches:
                self.metrics["matches"] += n_matches
        if rt.watermark != watermark:
            self.metrics["watermarks"] += 1
        if self._failures:
            self._progress(tp, "watermark")  # one from before the switch
        if switched:
            ahead = max(0, (rt.engine.newest_state_ms() or rec.ts_ms) - rec.ts_ms)
            logger.log(
                logging.WARNING if ahead > STEP_BACK_MS else logging.INFO,
                "partition %s takes the time from the log from offset %d on; its open windows and "
                "sequences are up to %.0f s ahead of that record, and time stands still for them "
                "until the log gets there",
                tp,
                rec.offset,
                ahead / 1000,
            )
        if clock.steps_back != steps:
            self.metrics["append_time_steps_back"] += 1
            logger.warning(
                "partition %s offset %d: the clock of the broker went back %.0f s; time stands "
                "still in this partition until it has caught up",
                tp,
                rec.offset,
                clock.behind_ms / 1000,
            )
        return now

    def _watermark_error(
        self, tp: TopicPartition, what: str, exc: BaseException | None = None
    ) -> None:
        """Count a policy failure; log it (traceback included) only the first time this
        partition shows this failure (at most ``_MAX_LOGGED_WM_ERRORS`` distinct ones)."""
        self.metrics["watermark_errors"] += 1
        logged = self._wm_errors_logged.setdefault(tp, set())
        if what in logged or len(logged) >= _MAX_LOGGED_WM_ERRORS:
            return
        logged.add(what)
        logger.error(
            "watermark policy of partition %s %s (logged once, counted in "
            "metrics['watermark_errors'])",
            tp,
            what,
            exc_info=exc,
        )

    def _process(self, records: list[Record]) -> int:
        """Process one polled batch; returns the number of records discarded because their
        partition is backing off."""
        topics = self.config.topics
        shared_topics = self._shared_topics
        runtimes = self._runtimes
        emit = self.sink.emit
        every = self.config.snapshot_every_events
        since = self._since
        dirty = self._dirty
        max_ts = self._step_max_ts
        n_records = n_events = n_matches = n_unknown = n_discarded = n_backoff = 0
        failures = self._failures
        poison = self._poison
        retry_at = self._retry_at
        now = self.clock.now_ms()
        max_skew = self.config.max_future_skew_ms
        clock_ms = self.clock.now_ms
        beat = self._beat
        asleep = self._asleep
        event_time = self._event_time
        create_time = self._create_time
        newest_append = self._newest_append
        save_switch = self._save_switch
        stream_events = self._stream_events
        touched: set[TopicPartition] = set()
        skip = self._skip  # partitions reset/sought in this batch (``_reset`` adds to it)
        skip.clear()
        seek_check = self._seek_check
        stall_ms = self._stall_ms
        routed_topics = self._routed_topics
        try:
            for i, rec in enumerate(records):
                beat()
                arrival = clock_ms()
                seen_ms = self._seen_ms
                if self._unconfirmed or (seen_ms is not None and arrival - seen_ms >= stall_ms):
                    if not self._still_owner():
                        self._put_back(records[i:])
                        break
                    arrival = clock_ms()
                self._seen_ms = arrival
                tp = (rec.topic, rec.partition)
                if tp in skip:
                    n_discarded += 1
                    if retry_at.get(tp, now) > now and tp in self._pending:
                        n_backoff += 1
                    continue
                rt = runtimes.get(tp)
                if rt is None:
                    # no runtime: its assignment failed (retried each step), or the source
                    # delivered records before the assignment; once installed, the source is
                    # sought to the restore point and redelivers these records
                    n_discarded += 1
                    skip.add(tp)
                    if tp not in self._pending:
                        self._install(tp)
                    if retry_at.get(tp, now) > now and tp in self._pending:
                        n_backoff += 1
                    continue
                if rec.offset < rt.next_offset:  # already processed: never feed it twice
                    n_discarded += 1
                    continue
                if seek_check and tp in seek_check and self._seek_gap(tp, rt, rec):
                    n_discarded += 1
                    skip.add(tp)
                    continue
                if routed_topics and rec.topic in routed_topics:
                    touched.add(tp)
                    if not self._take_routed(tp, rt, rec, arrival):
                        continue  # reset: the rest of the batch is redelivered
                    if failures:
                        self._progress(tp, "record", rec.offset)
                    n_records += 1
                    dirty.add(tp)
                    n = since.get(tp, 0) + 1
                    since[tp] = n
                    if n >= every and not (
                        0 <= clock_ms() - self._last_ckpt_ms[tp] < self.checkpoint_pause_ms()
                    ):
                        self._checkpoint(tp)
                    continue
                stream = topics.get(rec.topic)
                shared = shared_topics.get(rec.topic) if stream is None else None
                if stream is None and shared is None:
                    n_unknown += 1
                    rt.next_offset = rec.offset + 1
                    n_records += 1
                    continue
                touched.add(tp)
                # time of the stateful processing-time rules (None: the event timestamp)
                rule_now: int | None = None
                if not event_time:
                    if rec.append_time or rt.clock is not None:
                        rule_now = self._read_time(tp, rt, rec, arrival)
                        if rule_now is None:
                            continue  # reset: the rest of the batch is redelivered
                    else:
                        if asleep and tp in asleep:
                            self._wake(tp, arrival)
                        create_time.add(tp)
                        rule_now = arrival
                elif rec.append_time:
                    newest_append[tp] = max(rec.ts_ms, newest_append.get(tp, rec.ts_ms))
                event_ts: int | None = None  # of the event the engine processed
                if poison and rec.offset in poison.get(tp, ()):
                    pass  # quarantined poison record: already dead-lettered, consumed
                elif not rec.value and rec.is_time_marker:
                    if rec.append_time and self._markers is not None:
                        self._markers.read_back(tp, rec.ts_ms, rec.offset)
                else:
                    failed = "invalid"
                    try:
                        event, ts_ms = decode_record(rec)
                        if shared is not None:
                            failed = "stream"
                            stream = self._shared_stream(rec, event, shared)
                        assert stream is not None
                        failed = "future"
                        if rec.append_time:  # not ``arrival``: its clock may be wrong
                            clock = rt.clock
                            newest = newest_append[tp] if clock is None else clock.newest_ms
                            assert newest is not None
                            check_future_skew(ts_ms, newest, max_skew, "the append time")
                        else:
                            check_future_skew(ts_ms, arrival, max_skew)
                    except DecodeError as exc:
                        if failed == "future":
                            self.metrics["future_timestamps"] += 1
                        self._log_skip(rec, failed, exc.reason)
                        self._dead_letter(rec, exc.reason)
                    else:
                        seen_id = self._event_id(rec) if rec.headers else None
                        if seen_id is not None and rt.event_dedup.is_repeat(seen_id, rec.ts_ms):
                            # a resent event: consumed, not run; the copy keeps its id in the window
                            rt.event_dedup.seen(seen_id, rec.ts_ms)
                            self.metrics["event_repeats_dropped"] += 1
                        else:
                            event_id = f"{rec.topic}:{rec.partition}:{rec.offset}"
                            seen = max_ts.get(tp)
                            if seen is None or ts_ms > seen:
                                max_ts[tp] = ts_ms
                            try:
                                matches = rt.engine.on_event(
                                    event, ts_ms, stream, event_id=event_id, now_ms=rule_now
                                )
                            except Exception as exc:  # engine error: poisonable
                                logger.exception(
                                    "engine failed on %s offset %d; resetting", tp, rec.offset
                                )
                                self._failed(tp, rec, exc, poisonable=True)
                                continue
                            for overflow in rt.engine.take_overflows():
                                self._overflow(*overflow)
                            if self._state_budget.keys_shed != self._shed_reported:
                                self._report_shed()
                            if seen_id is not None:
                                rt.event_dedup.seen(seen_id, rec.ts_ms)
                                self.metrics["event_dedup_keys_shed"] = self._event_keys.shed
                            n_events += 1
                            if stream in stream_events:  # ``_count_stream`` without a call
                                stream_events[stream] += 1
                                if not rt.engine.reads(stream):
                                    self.metrics["events_without_rule"] += 1
                            else:
                                self._count_stream(rt, stream)
                            if rec.headers and shared is None:
                                self._check_foreign(rec, stream)
                            try:
                                for m in matches:
                                    emit(m)
                                    n_matches += 1
                            except FatalSinkError:
                                raise
                            except Exception as exc:  # sink error: never poison
                                logger.exception(
                                    "sink emit failed for %s offset %d; resetting", tp, rec.offset
                                )
                                self._failed(tp, rec, exc, poisonable=False)
                                continue
                            event_ts = ts_ms
                if failures:
                    self._progress(tp, "record", rec.offset)
                rt.next_offset = rec.offset + 1
                n_records += 1
                dirty.add(tp)
                n = since.get(tp, 0) + 1
                since[tp] = n
                # before the checkpoint, so that a snapshot holds the watermark of its records
                if event_ts is not None and event_time:
                    wm = self._next_watermark(tp, rt, self._wm_policies[tp], event_ts, now)
                    if wm is not None and not self._apply_watermark(tp, rt, wm):
                        continue  # reset: the rest of the batch is redelivered
                if save_switch and tp in save_switch:
                    save_switch.discard(tp)
                    self._checkpoint(tp)
                # (below 0: the clock jumped backwards)
                elif n >= every and not (
                    0 <= clock_ms() - self._last_ckpt_ms[tp] < self.checkpoint_pause_ms()
                ):
                    self._checkpoint(tp)
        finally:  # counters stay exact if a crash (BaseException) escapes mid-batch
            metrics = self.metrics
            metrics["records"] += n_records
            metrics["events"] += n_events
            metrics["matches"] += n_matches
            metrics["unknown_topic"] += n_unknown
            metrics["records_discarded"] += n_discarded
            self._collect_rule_errors(touched)
        return n_backoff

    def _event_id(self, rec: Record) -> EventId | None:
        """The id of a resent event in the header of ``rec``, if it has one that counts (module
        doc, Resent events)."""
        for name, value in rec.headers:
            if name == EVENT_ID_HEADER:
                found = read_event_id(value)
                if found is None and value is not None and not value.startswith(ROUTE_ID_PREFIX):
                    self.metrics["event_ids_invalid"] += 1
                    if not self._invalid_id_logged:
                        self._invalid_id_logged = True
                        logger.warning(
                            "a record of %s has a header %s whose key is empty or longer than %d "
                            "characters: it is processed, and never dropped as a resent event "
                            "(metric event_ids_invalid; logged once)",
                            (rec.topic, rec.partition),
                            EVENT_ID_HEADER,
                            MAX_KEY_CHARS,
                        )
                return found
        return None

    def warnings(self) -> list[str]:
        """What is not as it should be without making the worker unhealthy: ``event_dedup_shedding``
        once a key of resent events was forgotten because of ``event_dedup_max_keys``. For any
        thread."""
        found = [w for w in (self._event_keys.warning, self._routed_warning) if w is not None]
        if self._state_budget.shedding():
            found.append(STATE_SHEDDING_WARNING)
        return found

    def _shared_stream(self, rec: Record, event: Mapping[str, Any], shared: SharedTopic) -> str:
        """The stream of a record of a shared topic (module doc, Shared topics); raises
        :class:`DecodeError` if there is none, or if it belongs to a topic of its own."""
        stream = record_stream(rec.headers, event, shared, unreadable=rec.headers_unreadable)
        topic = self._topic_of.get(stream)
        # (rules with state on the default stream are refused if another topic feeds it too). A
        # routed topic holds copies of the events of any topic, and only routed rules run there
        if topic is not None and stream != shared.default and rec.topic not in self._routed_topics:
            raise DecodeError(
                f"the record names stream {stream!r}, but this worker takes that stream from "
                f"topic {topic!r}"
            )
        return stream

    def _count_stream(self, rt: PartitionRuntime, stream: str) -> None:
        counts = self._stream_events
        if stream in counts:
            counts[stream] += 1
        elif stream != OTHER_STREAMS and len(counts) < MAX_STREAM_SERIES:
            counts[stream] = 1
        else:
            self._other_stream_events += 1
        if not rt.engine.reads(stream):
            self.metrics["events_without_rule"] += 1

    def _check_foreign(self, rec: Record, stream: str) -> None:
        """Count an event of a topic of one stream whose header names another one."""
        own = stream.encode()
        named = next(
            (v for k, v in rec.headers if k == STREAM_HEADER and v is not None and v != own), None
        )
        if named is None:
            return
        self.metrics["foreign_stream_events"] += 1
        if rec.topic in self._foreign_logged:
            return
        self._foreign_logged.add(rec.topic)
        option = f"--shared-events {rec.topic}={stream}"
        if STREAM_NAME_RE.fullmatch(stream) is None:
            option = (
                f"--shared-events and a default stream whose name matches {STREAM_NAME_RE.pattern}"
            )
        logger.warning(
            "topic %r partition %d offset %d: the record names stream %r, but this worker takes "
            "every event of the topic for stream %r. If the topic holds several streams, start "
            "every worker with %s (logged once per topic, counted in "
            "metrics['foreign_stream_events'])",
            rec.topic,
            rec.partition,
            rec.offset,
            named[:64].decode("utf-8", "replace"),
            stream,
            option,
        )

    def _seek_gap(self, tp: TopicPartition, rt: PartitionRuntime, rec: Record) -> bool:
        """First record of ``tp`` at or past ``next_offset`` after a seek: returns whether
        it reveals an ignored seek (the batch's records of ``tp`` must then be discarded)."""
        retried = self._seek_check.pop(tp)
        if rec.offset == rt.next_offset:
            return False
        if self._source_seek_pending(rt):
            # the source has not applied our seek yet: never take this record as proof of a
            # real hole; drop the batch for the partition and keep the check as it was
            self._seek_check[tp] = retried
            self.metrics["seek_pending_discards"] += 1
            return True
        if retried:  # the offsets really are missing (compaction, markers, retention)
            self.metrics["seek_gaps_accepted"] += 1
            logger.warning(
                "partition %s: offsets %d..%d are missing from the log after a re-seek; "
                "continuing at %d",
                tp,
                rt.next_offset,
                rec.offset - 1,
                rec.offset,
            )
            return False
        self.metrics["seek_gaps"] += 1
        logger.warning(
            "partition %s: first record after a seek to %d has offset %d; seeking again",
            tp,
            rt.next_offset,
            rec.offset,
        )
        try:
            self.source.seek(rt.topic, rt.partition, rt.next_offset)
        except Exception as exc:
            logger.exception("re-seek of partition %s failed; resetting", tp)
            self._failed(tp, rec, exc, poisonable=False)
            return True
        self._seek_check[tp] = True
        return True

    def _source_seek_pending(self, rt: PartitionRuntime) -> bool:
        pending = getattr(self.source, "seek_pending", None)
        if pending is None:
            return False
        try:
            return bool(pending(rt.topic, rt.partition))
        except Exception:
            logger.exception("source.seek_pending failed; assuming no pending seek")
            return False

    def _collect_rule_errors(self, tps: set[TopicPartition]) -> None:
        for tp in tps:
            rt = self._runtimes.get(tp)
            if rt is None:
                continue
            now = rt.engine.stats["rule_errors"]
            self.metrics["rule_errors"] += now - self._rule_errors_seen.get(tp, 0)
            self._rule_errors_seen[tp] = now

    def _log_skip(self, rec: Record, kind: str, reason: str) -> None:
        """Log the first record of each ``kind`` skipped in a partition; the rest are counted."""
        tp = (rec.topic, rec.partition)
        if (tp, kind) in self._skips_logged:
            return
        self._skips_logged.add((tp, kind))
        logger.warning(
            "partition %s offset %d skipped: %s (the next ones of this kind are only counted, in "
            "metrics[%r])",
            tp,
            rec.offset,
            reason[:_MAX_REASON],
            "future_timestamps" if kind == "future" else "dead_lettered",
        )

    def _dead_letter(self, rec: Record, reason: str) -> None:
        """Hand a skipped record to the dead-letter sink; a failing ``put`` is counted (and
        logged once per worker): the record is consumed anyway."""
        self.metrics["dead_lettered"] += 1
        dead_letter = self.dead_letter
        if dead_letter is None:
            return
        try:
            dead_letter.put(rec, reason)
        except Exception:
            self.metrics["dead_letter_failures"] += 1
            if not self._dl_failure_logged:
                self._dl_failure_logged = True
                logger.exception(
                    "dead letter put failed for %s offset %d; the record is skipped anyway "
                    "(logged once, counted in metrics['dead_letter_failures'])",
                    (rec.topic, rec.partition),
                    rec.offset,
                )

    def run(
        self,
        stop: Callable[[], bool],
        idle_sleep: Callable[[float], None] | None = None,
    ) -> None:
        """Call :meth:`step` until ``stop()`` is true (sleeping ``0.01`` s after a step that
        returned 0: idle, or only backing-off partitions), then checkpoint every partition
        (:meth:`Worker.stop`)."""
        sleep = time.sleep if idle_sleep is None else idle_sleep
        while not stop():
            if self.step() == 0:
                sleep(0.01)
        self.stop()
